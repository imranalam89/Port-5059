//+------------------------------------------------------------------+
//|                                            SyndicateBridgeEA.mq5 |
//|                     AgentsTeam Port 5059 - Multi-Broker MT5 Bridge |
//|   Connects XM Global MT5 (Demo/Live) 24/7 to Port 5059 Engine     |
//+------------------------------------------------------------------+
#property copyright "AgentsTeam Port 5059"
#property version   "2.00"
#property strict

input string InpBridgeUrl          = "http://62.72.31.29:5059"; // Port 5059 Base URL (Allow in Tools -> Options -> Expert Advisors)
input string InpBridgeToken        = "";                        // Bridge Token (Copy from Port 5059 Admin -> Account Settings)
input int    InpPollSeconds        = 1;                         // Command Poll Interval (Seconds)
input int    InpHeartbeatSeconds   = 15;                        // Balance & Symbol Spec Sync Interval (Seconds)
input int    InpDefaultMagic       = 505901;                    // Fallback Magic Number
input int    InpSlippagePoints     = 80;                        // Max Slippage Deviation (Points)
input bool   InpEnforceMaxSpread   = false;                     // Enforce max_spread_pts Filter
input string InpGoldSymbol         = "";                        // Optional XAUTUSD Override (blank = auto GOLD# / XAUUSD#)
input string InpBtcSymbol          = "";                        // Optional BTCUSD Override  (blank = auto BTCUSD#)
input string InpEthSymbol          = "";                        // Optional ETHUSD Override  (blank = auto ETHUSD#)

string   g_execCmdIds[64];
int      g_execCmdIdx         = 0;
ulong    g_closingTickets[32];
int      g_closingTicketIdx   = 0;
datetime g_lastHeartbeatTs    = 0;
string   g_lastBridgeStatus   = "INITIALIZING";
int      g_lastHttpCode       = 0;
int      g_totalExecCount     = 0;
string   g_cachedGoldSym      = "";
string   g_cachedBtcSym       = "";
string   g_cachedEthSym       = "";
string   g_effectiveUrl       = "";
string   g_effectiveToken     = "";
int      g_repSeq             = 0;
bool     g_usingFileRelay     = false;

string CleanAsciiSymbol(string raw);
void   ParseAndExecutePollResponse(const string &resp);

//+------------------------------------------------------------------+
//| Load auto-configured token/url from MQL5/Files/bridge_config.txt |
//+------------------------------------------------------------------+
void LoadAutoBridgeConfig()
{
   g_effectiveUrl   = InpBridgeUrl;
   g_effectiveToken = CleanAsciiSymbol(InpBridgeToken);
   if(FileIsExist("bridge_config.txt", 0))
   {
      int fh = FileOpen("bridge_config.txt", FILE_READ | FILE_TXT | FILE_ANSI | FILE_SHARE_READ);
      if(fh != INVALID_HANDLE)
      {
         while(!FileIsEnding(fh))
         {
            string ln = FileReadString(fh);
            StringTrimLeft(ln);
            StringTrimRight(ln);
            if(StringFind(ln, "TOKEN=") == 0 && StringLen(g_effectiveToken) == 0)
               g_effectiveToken = CleanAsciiSymbol(StringSubstr(ln, 6));
            else if(StringFind(ln, "URL=") == 0 && StringLen(ln) > 4)
               g_effectiveUrl = StringSubstr(ln, 4);
         }
         FileClose(fh);
      }
   }
}

//+------------------------------------------------------------------+
//| Write report JSON via MQL5/Files local relay (zero WebRequest)   |
//+------------------------------------------------------------------+
bool WriteFileRelayReport(const string &jsonPayload)
{
   g_repSeq = (g_repSeq + 1) % 100000;
   string fn = StringFormat("rep_%I64u_%05d.json", GetTickCount64(), g_repSeq);
   int fh = FileOpen(fn, FILE_WRITE | FILE_TXT | FILE_ANSI);
   if(fh == INVALID_HANDLE)
      return false;
   FileWriteString(fh, jsonPayload);
   FileClose(fh);
   g_usingFileRelay = true;
   return true;
}

//+------------------------------------------------------------------+
//| Touch heartbeat file & consume cmd_*.json from local VPS relay   |
//+------------------------------------------------------------------+
bool PollFileRelayCommands()
{
   int hb = FileOpen("bridge_alive.txt", FILE_WRITE | FILE_TXT | FILE_ANSI | FILE_SHARE_READ);
   if(hb != INVALID_HANDLE)
   {
      FileWriteString(hb, IntegerToString((long)TimeCurrent()));
      FileClose(hb);
   }

   string foundFiles[32];
   int foundCount = 0;
   string fileName = "";
   long searchHandle = FileFindFirst("cmd_*.json", fileName, 0);
   if(searchHandle != INVALID_HANDLE)
   {
      do
      {
         if(foundCount < 32)
         {
            foundFiles[foundCount] = fileName;
            foundCount++;
         }
      }
      while(FileFindNext(searchHandle, fileName));
      FileFindClose(searchHandle);
   }

   for(int i = 0; i < foundCount; i++)
   {
      string fn = foundFiles[i];
      int fh = FileOpen(fn, FILE_READ | FILE_TXT | FILE_ANSI | FILE_SHARE_READ);
      if(fh != INVALID_HANDLE)
      {
         string content = "";
         while(!FileIsEnding(fh))
            content += FileReadString(fh) + "\n";
         FileClose(fh);
         FileDelete(fn, 0);
         if(StringLen(content) > 2)
            ParseAndExecutePollResponse(content);
      }
   }
   return FileIsExist("relay_online.txt", 0);
}

//+------------------------------------------------------------------+
//| Utility: Strip invisible Unicode / whitespace chars              |
//+------------------------------------------------------------------+
string CleanAsciiSymbol(string raw)
{
   string out = "";
   int n = StringLen(raw);
   for(int i = 0; i < n; i++)
   {
      ushort ch = StringGetCharacter(raw, i);
      if(ch >= 33 && ch <= 126 && ch != '"' && ch != '\'' && ch != '\\')
      {
         string s = " ";
         StringSetCharacter(s, 0, ch);
         out += s;
      }
   }
   return out;
}

//+------------------------------------------------------------------+
//| Utility: Trim URL trailing slash                                 |
//+------------------------------------------------------------------+
string BaseUrlClean()
{
   string u = (StringLen(g_effectiveUrl) > 0) ? g_effectiveUrl : InpBridgeUrl;
   StringTrimLeft(u);
   StringTrimRight(u);
   int len = StringLen(u);
   while(len > 0 && StringSubstr(u, len - 1, 1) == "/")
   {
      u = StringSubstr(u, 0, len - 1);
      len = StringLen(u);
   }
   return u;
}

string ActiveTokenClean()
{
   if(StringLen(g_effectiveToken) > 0)
      return g_effectiveToken;
   return CleanAsciiSymbol(InpBridgeToken);
}

//+------------------------------------------------------------------+
//| Utility: Escape JSON string                                      |
//+------------------------------------------------------------------+
string JsonEscape(string s)
{
   StringReplace(s, "\\", "\\\\");
   StringReplace(s, "\"", "\\\"");
   StringReplace(s, "\r", " ");
   StringReplace(s, "\n", " ");
   return s;
}

//+------------------------------------------------------------------+
//| Check if MT5 symbol exists and is tradeable                      |
//+------------------------------------------------------------------+
bool TryEnableSymbol(string cand)
{
   cand = CleanAsciiSymbol(cand);
   if(StringLen(cand) == 0)
      return false;
   bool isCustom = false;
   if(!SymbolExist(cand, isCustom))
      return false;
   if(!SymbolSelect(cand, true))
      return false;
   long tradeMode = SymbolInfoInteger(cand, SYMBOL_TRADE_MODE);
   if(tradeMode == SYMBOL_TRADE_MODE_DISABLED)
      return false;
   return true;
}

//+------------------------------------------------------------------+
//| Auto-resolve canonical symbol (XAUTUSD/BTCUSD/ETHUSD) on XM MT5  |
//+------------------------------------------------------------------+
string ResolveBrokerSymbol(string canonicalSym, string hintedSym = "")
{
   string canon = CleanAsciiSymbol(canonicalSym);
   StringToUpper(canon);
   string hint = CleanAsciiSymbol(hintedSym);

   if(canon == "XAUTUSD" || canon == "XAUUSD" || canon == "GOLD")
   {
      if(StringLen(CleanAsciiSymbol(InpGoldSymbol)) > 0 && TryEnableSymbol(InpGoldSymbol))
         return CleanAsciiSymbol(InpGoldSymbol);
      if(StringLen(g_cachedGoldSym) > 0 && TryEnableSymbol(g_cachedGoldSym))
         return g_cachedGoldSym;
      if(StringLen(hint) > 0 && hint != "XAUTUSD" && TryEnableSymbol(hint))
      {
         g_cachedGoldSym = hint;
         return hint;
      }
      string goldCands[] = {"GOLD#", "GOLD.i#", "XAUUSD#", "XAUUSD.i#", "GOLD", "XAUUSD", "GOLDm#", "GOLDmicro#", "GOLDmicro", "XAUUSDm#", "XAUTUSD"};
      for(int i = 0; i < ArraySize(goldCands); i++)
      {
         if(TryEnableSymbol(goldCands[i]))
         {
            g_cachedGoldSym = goldCands[i];
            return g_cachedGoldSym;
         }
      }
      int total = SymbolsTotal(false);
      for(int i = 0; i < total; i++)
      {
         string nm = SymbolName(i, false);
         string up = nm;
         StringToUpper(up);
         if((StringFind(up, "GOLD") == 0 || StringFind(up, "XAUUSD") == 0) && StringFind(up, "EUR") < 0 && StringFind(up, "AUD") < 0)
         {
            if(TryEnableSymbol(nm))
            {
               g_cachedGoldSym = nm;
               return nm;
            }
         }
      }
      return hint;
   }

   if(canon == "BTCUSD" || canon == "BTCUSDT")
   {
      if(StringLen(CleanAsciiSymbol(InpBtcSymbol)) > 0 && TryEnableSymbol(InpBtcSymbol))
         return CleanAsciiSymbol(InpBtcSymbol);
      if(StringLen(g_cachedBtcSym) > 0 && TryEnableSymbol(g_cachedBtcSym))
         return g_cachedBtcSym;
      if(StringLen(hint) > 0 && TryEnableSymbol(hint))
      {
         g_cachedBtcSym = hint;
         return hint;
      }
      string btcCands[] = {"BTCUSD#", "BTCUSD.i#", "BTCUSD", "BTCUSDm#", "BTCUSDmicro#", "BTCUSDmicro", "BTCUSDT#", "BTCUSDT"};
      for(int i = 0; i < ArraySize(btcCands); i++)
      {
         if(TryEnableSymbol(btcCands[i]))
         {
            g_cachedBtcSym = btcCands[i];
            return g_cachedBtcSym;
         }
      }
      int total = SymbolsTotal(false);
      for(int i = 0; i < total; i++)
      {
         string nm = SymbolName(i, false);
         string up = nm;
         StringToUpper(up);
         if(StringFind(up, "BTCUSD") == 0 && TryEnableSymbol(nm))
         {
            g_cachedBtcSym = nm;
            return nm;
         }
      }
      return hint;
   }

   if(canon == "ETHUSD" || canon == "ETHUSDT")
   {
      if(StringLen(CleanAsciiSymbol(InpEthSymbol)) > 0 && TryEnableSymbol(InpEthSymbol))
         return CleanAsciiSymbol(InpEthSymbol);
      if(StringLen(g_cachedEthSym) > 0 && TryEnableSymbol(g_cachedEthSym))
         return g_cachedEthSym;
      if(StringLen(hint) > 0 && TryEnableSymbol(hint))
      {
         g_cachedEthSym = hint;
         return hint;
      }
      string ethCands[] = {"ETHUSD#", "ETHUSD.i#", "ETHUSD", "ETHUSDm#", "ETHUSDmicro#", "ETHUSDmicro", "ETHUSDT#", "ETHUSDT"};
      for(int i = 0; i < ArraySize(ethCands); i++)
      {
         if(TryEnableSymbol(ethCands[i]))
         {
            g_cachedEthSym = ethCands[i];
            return g_cachedEthSym;
         }
      }
      int total = SymbolsTotal(false);
      for(int i = 0; i < total; i++)
      {
         string nm = SymbolName(i, false);
         string up = nm;
         StringToUpper(up);
         if(StringFind(up, "ETHUSD") == 0 && TryEnableSymbol(nm))
         {
            g_cachedEthSym = nm;
            return nm;
         }
      }
      return hint;
   }

   if(StringLen(hint) > 0 && TryEnableSymbol(hint))
      return hint;
   return canon;
}

//+------------------------------------------------------------------+
//| Reverse-map broker symbol back to Port 5059 canonical symbol     |
//+------------------------------------------------------------------+
string BrokerToCanonicalSymbol(string brokerSym)
{
   string up = CleanAsciiSymbol(brokerSym);
   StringToUpper(up);
   if(StringLen(g_cachedGoldSym) > 0 && brokerSym == g_cachedGoldSym)
      return "XAUTUSD";
   if(StringLen(g_cachedBtcSym) > 0 && brokerSym == g_cachedBtcSym)
      return "BTCUSD";
   if(StringLen(g_cachedEthSym) > 0 && brokerSym == g_cachedEthSym)
      return "ETHUSD";
   if(StringFind(up, "GOLD") >= 0 || StringFind(up, "XAU") >= 0)
      return "XAUTUSD";
   if(StringFind(up, "BTC") >= 0)
      return "BTCUSD";
   if(StringFind(up, "ETH") >= 0)
      return "ETHUSD";
   return brokerSym;
}

//+------------------------------------------------------------------+
//| Idempotency Tracking                                             |
//+------------------------------------------------------------------+
bool WasCmdExecuted(string cmdId)
{
   if(StringLen(cmdId) == 0)
      return false;
   for(int i = 0; i < 64; i++)
   {
      if(g_execCmdIds[i] == cmdId)
         return true;
   }
   return false;
}

void MarkCmdExecuted(string cmdId)
{
   if(StringLen(cmdId) == 0)
      return;
   g_execCmdIds[g_execCmdIdx % 64] = cmdId;
   g_execCmdIdx = (g_execCmdIdx + 1) % 64;
}

void MarkTicketClosingByEA(ulong ticket)
{
   g_closingTickets[g_closingTicketIdx % 32] = ticket;
   g_closingTicketIdx = (g_closingTicketIdx + 1) % 32;
}

bool WasTicketClosedByEA(ulong ticket)
{
   if(ticket == 0)
      return false;
   for(int i = 0; i < 32; i++)
   {
      if(g_closingTickets[i] == ticket)
         return true;
   }
   return false;
}

//+------------------------------------------------------------------+
//| Lightweight JSON Field Extractors                                |
//+------------------------------------------------------------------+
int FindJsonKeyValuePos(const string &json, const string &key)
{
   string pat = "\"" + key + "\"";
   int pos = StringFind(json, pat);
   if(pos < 0)
      return -1;
   int colon = StringFind(json, ":", pos + StringLen(pat));
   if(colon < 0)
      return -1;
   int p = colon + 1;
   int n = StringLen(json);
   while(p < n)
   {
      ushort c = StringGetCharacter(json, p);
      if(c != ' ' && c != '\t' && c != '\r' && c != '\n')
         break;
      p++;
   }
   return (p < n) ? p : -1;
}

string JsonGetString(const string &json, const string &key, string defVal = "")
{
   int p = FindJsonKeyValuePos(json, key);
   if(p < 0)
      return defVal;
   if(StringGetCharacter(json, p) != '"')
      return defVal;
   p++;
   string out = "";
   int n = StringLen(json);
   while(p < n)
   {
      ushort c = StringGetCharacter(json, p);
      if(c == '\\' && p + 1 < n)
      {
         p++;
         ushort esc = StringGetCharacter(json, p);
         string s = " ";
         StringSetCharacter(s, 0, esc);
         out += s;
      }
      else if(c == '"')
      {
         return out;
      }
      else
      {
         string s = " ";
         StringSetCharacter(s, 0, c);
         out += s;
      }
      p++;
   }
   return out;
}

double JsonGetDouble(const string &json, const string &key, double defVal = 0.0)
{
   int p = FindJsonKeyValuePos(json, key);
   if(p < 0)
      return defVal;
   if(StringGetCharacter(json, p) == '"')
      return StringToDouble(JsonGetString(json, key, DoubleToString(defVal, 6)));
   string num = "";
   int n = StringLen(json);
   while(p < n)
   {
      ushort c = StringGetCharacter(json, p);
      if((c >= '0' && c <= '9') || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E')
      {
         string s = " ";
         StringSetCharacter(s, 0, c);
         num += s;
      }
      else
      {
         break;
      }
      p++;
   }
   if(StringLen(num) == 0)
      return defVal;
   return StringToDouble(num);
}

long JsonGetLong(const string &json, const string &key, long defVal = 0)
{
   return (long)MathRound(JsonGetDouble(json, key, (double)defVal));
}

//+------------------------------------------------------------------+
//| Select valid filling mode for XM / ECN / STP symbol              |
//+------------------------------------------------------------------+
ENUM_ORDER_TYPE_FILLING GetSymbolFillingMode(const string &sym)
{
   uint filling = (uint)SymbolInfoInteger(sym, SYMBOL_FILLING_MODE);
   if((filling & SYMBOL_FILLING_FOK) != 0)
      return ORDER_FILLING_FOK;
   if((filling & SYMBOL_FILLING_IOC) != 0)
      return ORDER_FILLING_IOC;
   return ORDER_FILLING_RETURN;
}

//+------------------------------------------------------------------+
//| Normalize volume to broker [min, max] and lot step (0.01)        |
//+------------------------------------------------------------------+
double NormalizeBrokerLots(const string &sym, double reqLots)
{
   double volMin  = SymbolInfoDouble(sym, SYMBOL_VOLUME_MIN);
   double volMax  = SymbolInfoDouble(sym, SYMBOL_VOLUME_MAX);
   double volStep = SymbolInfoDouble(sym, SYMBOL_VOLUME_STEP);
   if(volStep <= 0.0)
      volStep = 0.01;
   if(volMin <= 0.0)
      volMin = 0.01;
   if(volMax <= 0.0)
      volMax = 100.0;

   double steps = MathRound(reqLots / volStep);
   double norm  = steps * volStep;
   if(norm < volMin)
      norm = volMin;
   if(norm > volMax)
      norm = volMax;

   int lotDigits = 2;
   if(volStep >= 1.0)
      lotDigits = 0;
   else if(volStep >= 0.1)
      lotDigits = 1;
   else if(volStep >= 0.01)
      lotDigits = 2;
   else
      lotDigits = 3;
   return NormalizeDouble(norm, lotDigits);
}

//+------------------------------------------------------------------+
//| Minimum broker stop distance in price units                      |
//+------------------------------------------------------------------+
double GetMinStopDistancePrice(const string &sym)
{
   double pt       = SymbolInfoDouble(sym, SYMBOL_POINT);
   long   stopsLvl = SymbolInfoInteger(sym, SYMBOL_TRADE_STOPS_LEVEL);
   long   frzLvl   = SymbolInfoInteger(sym, SYMBOL_TRADE_FREEZE_LEVEL);
   long   maxPts   = MathMax(stopsLvl, frzLvl);
   if(pt <= 0.0)
      pt = 0.01;
   return MathMax((double)(maxPts + 3) * pt, 3.0 * pt);
}

//+------------------------------------------------------------------+
//| HTTP POST helper to /api/bridge/report                           |
//+------------------------------------------------------------------+
bool PostBridgeReport(const string &jsonPayload)
{
   string tok = ActiveTokenClean();
   if(StringLen(tok) == 0)
      return false;
   if(FileIsExist("relay_online.txt", 0))
      return WriteFileRelayReport(jsonPayload);

   string url = BaseUrlClean() + "/api/bridge/report?token=" + tok;
   string headers = "Content-Type: application/json\r\nX-Bridge-Token: " + tok + "\r\n";
   char postData[];
   char resultData[];
   string resultHeaders = "";
   int dataLen = StringToCharArray(jsonPayload, postData, 0, WHOLE_ARRAY, CP_UTF8);
   if(dataLen > 0)
      ArrayResize(postData, dataLen - 1); // strip trailing NUL byte

   ResetLastError();
   int code = WebRequest("POST", url, headers, 4000, postData, resultData, resultHeaders);
   g_lastHttpCode = code;
   if(code == 200)
      return true;
   return WriteFileRelayReport(jsonPayload);
}

//+------------------------------------------------------------------+
//| Build pair_specs JSON block for Gold, BTC, ETH                   |
//+------------------------------------------------------------------+
string BuildPairSpecsJson()
{
   string canons[3] = {"XAUTUSD", "BTCUSD", "ETHUSD"};
   string out = "{";
   int added = 0;
   for(int i = 0; i < 3; i++)
   {
      string bsym = ResolveBrokerSymbol(canons[i], "");
      if(StringLen(bsym) > 0 && TryEnableSymbol(bsym))
      {
         double cSize = SymbolInfoDouble(bsym, SYMBOL_TRADE_CONTRACT_SIZE);
         double tSize = SymbolInfoDouble(bsym, SYMBOL_TRADE_TICK_SIZE);
         if(cSize <= 0.0)
            cSize = 1.0;
         if(tSize <= 0.0)
            tSize = SymbolInfoDouble(bsym, SYMBOL_POINT);
         if(added > 0)
            out += ",";
         out += "\"" + canons[i] + "\":{"
                + "\"symbol\":\"" + JsonEscape(bsym) + "\","
                + "\"point_value\":" + DoubleToString(cSize, 6) + ","
                + "\"tick_size\":" + DoubleToString(tSize, 6)
                + "}";
         added++;
      }
   }
   out += "}";
   return out;
}

//+------------------------------------------------------------------+
//| Heartbeat: Report Balance, Free Margin, and Live XM Specs        |
//+------------------------------------------------------------------+
void SendHeartbeatAndSpecs()
{
   double bal  = AccountInfoDouble(ACCOUNT_BALANCE);
   double fMar = AccountInfoDouble(ACCOUNT_MARGIN_FREE);
   string tok  = ActiveTokenClean();
   if(StringLen(tok) == 0)
      return;

   string payload = "{"
                    + "\"bridge_token\":\"" + JsonEscape(tok) + "\","
                    + "\"wallet_balance_usd\":" + DoubleToString(bal, 2) + ","
                    + "\"free_margin_usd\":" + DoubleToString(fMar, 2) + ","
                    + "\"pair_specs\":" + BuildPairSpecsJson()
                    + "}";
   if(PostBridgeReport(payload))
      g_lastHeartbeatTs = TimeCurrent();
}

//+------------------------------------------------------------------+
//| Modify SL/TP on an existing open ticket                          |
//+------------------------------------------------------------------+
bool ModifyPositionSlTp(ulong ticket, const string &sym, double newSl, double newTp)
{
   int digits = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
   MqlTradeRequest req;
   MqlTradeResult  res;
   ZeroMemory(req);
   ZeroMemory(res);

   req.action   = TRADE_ACTION_SLTP;
   req.position = ticket;
   req.symbol   = sym;
   req.sl       = (newSl > 0.0) ? NormalizeDouble(newSl, digits) : 0.0;
   req.tp       = (newTp > 0.0) ? NormalizeDouble(newTp, digits) : 0.0;

   if(!OrderSend(req, res))
   {
      PrintFormat("[PORT 5059 BRIDGE] SLTP Modify failed ticket=%I64u sym=%s ret=%u err=%d",
                  ticket, sym, res.retcode, GetLastError());
      return false;
   }
   return (res.retcode == TRADE_RETCODE_DONE || res.retcode == TRADE_RETCODE_PLACED || res.retcode == TRADE_RETCODE_DONE_PARTIAL);
}

//+------------------------------------------------------------------+
//| Close whole or partial volume of an open position                |
//+------------------------------------------------------------------+
bool ClosePositionTicket(ulong ticket, const string &sym, double closeLots, long magic, const string &reason, double &outPrice)
{
   if(!PositionSelectByTicket(ticket))
      return false;

   long   posType = PositionGetInteger(POSITION_TYPE);
   double posVol  = PositionGetDouble(POSITION_VOLUME);
   double vol     = (closeLots > 0.0 && closeLots < posVol) ? NormalizeBrokerLots(sym, closeLots) : posVol;
   if(vol <= 0.0)
      vol = posVol;

   MqlTick tick;
   if(!SymbolInfoTick(sym, tick))
      return false;

   MqlTradeRequest req;
   MqlTradeResult  res;
   ZeroMemory(req);
   ZeroMemory(res);

   req.action       = TRADE_ACTION_DEAL;
   req.position     = ticket;
   req.symbol       = sym;
   req.volume       = vol;
   req.magic        = magic;
   req.deviation    = InpSlippagePoints;
   req.type_filling = GetSymbolFillingMode(sym);
   req.type         = (posType == POSITION_TYPE_BUY) ? ORDER_TYPE_SELL : ORDER_TYPE_BUY;
   req.price        = (posType == POSITION_TYPE_BUY) ? tick.bid : tick.ask;
   req.comment      = StringSubstr("5059_" + reason, 0, 28);

   if(vol >= posVol - 1e-6)
      MarkTicketClosingByEA(ticket);

   if(!OrderSend(req, res))
   {
      PrintFormat("[PORT 5059 BRIDGE] Close failed ticket=%I64u sym=%s ret=%u err=%d",
                  ticket, sym, res.retcode, GetLastError());
      return false;
   }
   if(res.retcode == TRADE_RETCODE_DONE || res.retcode == TRADE_RETCODE_DONE_PARTIAL || res.retcode == TRADE_RETCODE_PLACED)
   {
      outPrice = (res.price > 0.0) ? res.price : req.price;
      return true;
   }
   return false;
}

//+------------------------------------------------------------------+
//| Execute OPEN command from Port 5059                              |
//+------------------------------------------------------------------+
void ExecuteOpenCommand(
   const string &canonSym,
   const string &hintedSym,
   const string &direction,
   double reqLots,
   double slDist,
   double tpDist,
   double maxSpreadPts,
   long magic,
   const string &reason
)
{
   string sym = ResolveBrokerSymbol(canonSym, hintedSym);
   if(StringLen(sym) == 0 || !TryEnableSymbol(sym))
   {
      PrintFormat("[PORT 5059 BRIDGE] OPEN skipped: symbol not found for canonical=%s hint=%s", canonSym, hintedSym);
      return;
   }

   bool isLong = (direction == "LONG" || direction == "BUY");
   long wantType = isLong ? POSITION_TYPE_BUY : POSITION_TYPE_SELL;

   // Guard against duplicate open in same direction; close opposite if still open
   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong t = PositionGetTicket(i);
      if(t == 0 || !PositionSelectByTicket(t))
         continue;
      string pSym = PositionGetString(POSITION_SYMBOL);
      long   pMag = PositionGetInteger(POSITION_MAGIC);
      long   pTyp = PositionGetInteger(POSITION_TYPE);
      if(pSym == sym && (magic <= 0 || pMag == magic))
      {
         if(pTyp == wantType)
         {
            PrintFormat("[PORT 5059 BRIDGE] Duplicate OPEN ignored: already holding %s on %s (ticket=%I64u)", direction, sym, t);
            return;
         }
         else
         {
            double dummyPx = 0.0;
            ClosePositionTicket(t, sym, 0.0, magic, "FLIP_CLOSE", dummyPx);
         }
      }
   }

   MqlTick tick;
   if(!SymbolInfoTick(sym, tick) || tick.ask <= 0.0 || tick.bid <= 0.0)
   {
      PrintFormat("[PORT 5059 BRIDGE] OPEN skipped: no live tick for %s", sym);
      return;
   }

   double spreadPrice = tick.ask - tick.bid;
   if(InpEnforceMaxSpread && maxSpreadPts > 0.0 && spreadPrice > maxSpreadPts)
   {
      PrintFormat("[PORT 5059 BRIDGE] OPEN skipped on %s: spread %.4f > max_spread_pts %.4f", sym, spreadPrice, maxSpreadPts);
      return;
   }

   int    digits  = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
   double minDist = GetMinStopDistancePrice(sym);
   double lots    = NormalizeBrokerLots(sym, reqLots);
   double entryPx = isLong ? tick.ask : tick.bid;

   double slPx = 0.0;
   double tpPx = 0.0;
   if(slDist > 0.0)
   {
      double effSl = MathMax(slDist, minDist);
      slPx = isLong ? NormalizeDouble(entryPx - effSl, digits) : NormalizeDouble(entryPx + effSl, digits);
   }
   if(tpDist > 0.0)
   {
      double effTp = MathMax(tpDist, minDist);
      tpPx = isLong ? NormalizeDouble(entryPx + effTp, digits) : NormalizeDouble(entryPx - effTp, digits);
   }

   MqlTradeRequest req;
   MqlTradeResult  res;
   ZeroMemory(req);
   ZeroMemory(res);

   req.action       = TRADE_ACTION_DEAL;
   req.symbol       = sym;
   req.volume       = lots;
   req.type         = isLong ? ORDER_TYPE_BUY : ORDER_TYPE_SELL;
   req.price        = entryPx;
   req.sl           = slPx;
   req.tp           = tpPx;
   req.deviation    = InpSlippagePoints;
   req.magic        = magic;
   req.type_filling = GetSymbolFillingMode(sym);
   req.comment      = StringSubstr("5059_" + reason, 0, 28);

   bool sentOk = OrderSend(req, res);
   bool filled = (sentOk && (res.retcode == TRADE_RETCODE_DONE || res.retcode == TRADE_RETCODE_DONE_PARTIAL || res.retcode == TRADE_RETCODE_PLACED));

   // Fallback for strict Market-Execution symbols that disallow SL/TP inside initial market DEAL
   if(!filled && (res.retcode == TRADE_RETCODE_INVALID_STOPS || res.retcode == 10016))
   {
      req.sl = 0.0;
      req.tp = 0.0;
      ZeroMemory(res);
      sentOk = OrderSend(req, res);
      filled = (sentOk && (res.retcode == TRADE_RETCODE_DONE || res.retcode == TRADE_RETCODE_DONE_PARTIAL || res.retcode == TRADE_RETCODE_PLACED));
      if(filled && (slPx > 0.0 || tpPx > 0.0))
      {
         Sleep(50);
         for(int i = PositionsTotal() - 1; i >= 0; i--)
         {
            ulong t = PositionGetTicket(i);
            if(t != 0 && PositionSelectByTicket(t) && PositionGetString(POSITION_SYMBOL) == sym && PositionGetInteger(POSITION_MAGIC) == magic)
            {
               double openActual = PositionGetDouble(POSITION_PRICE_OPEN);
               double adjSl = (slDist > 0.0) ? (isLong ? openActual - MathMax(slDist, minDist) : openActual + MathMax(slDist, minDist)) : 0.0;
               double adjTp = (tpDist > 0.0) ? (isLong ? openActual + MathMax(tpDist, minDist) : openActual - MathMax(tpDist, minDist)) : 0.0;
               ModifyPositionSlTp(t, sym, adjSl, adjTp);
               break;
            }
         }
      }
   }

   if(filled)
   {
      g_totalExecCount++;
      double fillPx = (res.price > 0.0) ? res.price : entryPx;
      PrintFormat("[PORT 5059 BRIDGE] OPEN %s %s %.2f lots @ %.2f (SL=%.2f TP=%.2f)",
                  sym, direction, lots, fillPx, slPx, tpPx);

      string tok = ActiveTokenClean();
      double bal  = AccountInfoDouble(ACCOUNT_BALANCE);
      double fMar = AccountInfoDouble(ACCOUNT_MARGIN_FREE);
      string rep = "{"
                   + "\"bridge_token\":\"" + JsonEscape(tok) + "\","
                   + "\"canonical_symbol\":\"" + JsonEscape(canonSym) + "\","
                   + "\"symbol\":\"" + JsonEscape(sym) + "\","
                   + "\"fill_price\":" + DoubleToString(fillPx, digits) + ","
                   + "\"wallet_balance_usd\":" + DoubleToString(bal, 2) + ","
                   + "\"free_margin_usd\":" + DoubleToString(fMar, 2)
                   + "}";
      PostBridgeReport(rep);
   }
   else
   {
      PrintFormat("[PORT 5059 BRIDGE] OPEN FAILED %s %s %.2f lots ret=%u comment=%s err=%d",
                  sym, direction, lots, res.retcode, res.comment, GetLastError());
   }
}

//+------------------------------------------------------------------+
//| Execute MODIFY_SL command (monotonic trailing SL via offset)     |
//+------------------------------------------------------------------+
void ExecuteModifySlCommand(
   const string &canonSym,
   const string &hintedSym,
   double trailOffset,
   long magic,
   const string &reason
)
{
   string sym = ResolveBrokerSymbol(canonSym, hintedSym);
   if(StringLen(sym) == 0)
      return;

   MqlTick tick;
   if(!SymbolInfoTick(sym, tick))
      return;

   int    digits  = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
   double pt      = SymbolInfoDouble(sym, SYMBOL_POINT);
   double minDist = GetMinStopDistancePrice(sym);

   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong t = PositionGetTicket(i);
      if(t == 0 || !PositionSelectByTicket(t))
         continue;
      if(PositionGetString(POSITION_SYMBOL) != sym)
         continue;
      long pMag = PositionGetInteger(POSITION_MAGIC);
      if(magic > 0 && pMag != magic)
         continue;

      long   pType  = PositionGetInteger(POSITION_TYPE);
      bool   isLong = (pType == POSITION_TYPE_BUY);
      double sMult  = isLong ? 1.0 : -1.0;
      double openPx = PositionGetDouble(POSITION_PRICE_OPEN);
      double curSl  = PositionGetDouble(POSITION_SL);
      double curTp  = PositionGetDouble(POSITION_TP);
      double candSl = NormalizeDouble(openPx + sMult * trailOffset, digits);

      if(isLong)
      {
         double maxAllowedSl = NormalizeDouble(tick.bid - minDist, digits);
         if(candSl > maxAllowedSl)
            candSl = maxAllowedSl;
         if(candSl <= 0.0 || (curSl > 0.0 && candSl <= curSl + 0.5 * pt))
            continue;
      }
      else
      {
         double minAllowedSl = NormalizeDouble(tick.ask + minDist, digits);
         if(candSl < minAllowedSl)
            candSl = minAllowedSl;
         if(candSl <= 0.0 || (curSl > 0.0 && candSl >= curSl - 0.5 * pt))
            continue;
      }

      if(ModifyPositionSlTp(t, sym, candSl, curTp))
      {
         g_totalExecCount++;
         PrintFormat("[PORT 5059 BRIDGE] TRAIL SL %s ticket=%I64u -> %.2f (%s)", sym, t, candSl, reason);
      }
   }
}

//+------------------------------------------------------------------+
//| Execute PARTIAL_CLOSE or CLOSE command                           |
//+------------------------------------------------------------------+
void ExecuteCloseOrPartialCommand(
   const string &action,
   const string &canonSym,
   const string &hintedSym,
   double lots,
   long magic,
   const string &reason
)
{
   string sym = ResolveBrokerSymbol(canonSym, hintedSym);
   if(StringLen(sym) == 0)
      return;

   bool   isPartial = (action == "PARTIAL_CLOSE");
   double lastClosePx = 0.0;
   bool   anyClosed   = false;

   for(int i = PositionsTotal() - 1; i >= 0; i--)
   {
      ulong t = PositionGetTicket(i);
      if(t == 0 || !PositionSelectByTicket(t))
         continue;
      if(PositionGetString(POSITION_SYMBOL) != sym)
         continue;
      long pMag = PositionGetInteger(POSITION_MAGIC);
      if(magic > 0 && pMag != magic)
         continue;

      double closeVol = isPartial ? lots : 0.0;
      double cPx = 0.0;
      if(ClosePositionTicket(t, sym, closeVol, magic, reason, cPx))
      {
         g_totalExecCount++;
         lastClosePx = cPx;
         anyClosed = true;
         if(isPartial)
            break;
      }
   }

   if(anyClosed && !isPartial && lastClosePx > 0.0)
   {
      int digits = (int)SymbolInfoInteger(sym, SYMBOL_DIGITS);
      double bal  = AccountInfoDouble(ACCOUNT_BALANCE);
      double fMar = AccountInfoDouble(ACCOUNT_MARGIN_FREE);
      string tok  = ActiveTokenClean();
      string rep  = "{"
                    + "\"bridge_token\":\"" + JsonEscape(tok) + "\","
                    + "\"canonical_symbol\":\"" + JsonEscape(canonSym) + "\","
                    + "\"symbol\":\"" + JsonEscape(sym) + "\","
                    + "\"closed\":true,"
                    + "\"close_price\":" + DoubleToString(lastClosePx, digits) + ","
                    + "\"reason\":\"" + JsonEscape(reason) + "\","
                    + "\"wallet_balance_usd\":" + DoubleToString(bal, 2) + ","
                    + "\"free_margin_usd\":" + DoubleToString(fMar, 2)
                    + "}";
      PostBridgeReport(rep);
   }
}

//+------------------------------------------------------------------+
//| Process a single JSON command object from /api/bridge/poll       |
//+------------------------------------------------------------------+
void ProcessSingleCommandJson(const string &cmdObj)
{
   string cmdId     = JsonGetString(cmdObj, "cmd_id", "");
   if(WasCmdExecuted(cmdId))
      return;

   string action    = JsonGetString(cmdObj, "action", "");
   string sym       = JsonGetString(cmdObj, "symbol", "");
   string canonSym  = JsonGetString(cmdObj, "canonical_symbol", sym);
   string direction = JsonGetString(cmdObj, "direction", "LONG");
   double lots      = JsonGetDouble(cmdObj, "lots", 0.01);
   double slDist    = JsonGetDouble(cmdObj, "sl_dist", 0.0);
   double tpDist    = JsonGetDouble(cmdObj, "tp_dist", 0.0);
   double trailOff  = JsonGetDouble(cmdObj, "trail_offset", 0.0);
   double maxSpread = JsonGetDouble(cmdObj, "max_spread_pts", 0.0);
   long   magic     = JsonGetLong(cmdObj, "magic_number", InpDefaultMagic);
   string reason    = JsonGetString(cmdObj, "reason", "SIGNAL");

   MarkCmdExecuted(cmdId);

   if(action == "OPEN")
      ExecuteOpenCommand(canonSym, sym, direction, lots, slDist, tpDist, maxSpread, magic, reason);
   else if(action == "MODIFY_SL")
      ExecuteModifySlCommand(canonSym, sym, trailOff, magic, reason);
   else if(action == "PARTIAL_CLOSE" || action == "CLOSE")
      ExecuteCloseOrPartialCommand(action, canonSym, sym, lots, magic, reason);
}

//+------------------------------------------------------------------+
//| Parse commands array from /api/bridge/poll JSON response         |
//+------------------------------------------------------------------+
void ParseAndExecutePollResponse(const string &resp)
{
   int keyPos = StringFind(resp, "\"commands\"");
   if(keyPos < 0)
      return;
   int arrStart = StringFind(resp, "[", keyPos);
   if(arrStart < 0)
      return;

   int n = StringLen(resp);
   int depth = 0;
   int objStart = -1;
   bool inQuotes = false;

   for(int i = arrStart + 1; i < n; i++)
   {
      ushort c = StringGetCharacter(resp, i);
      if(c == '\\' && inQuotes)
      {
         i++;
         continue;
      }
      if(c == '"')
      {
         inQuotes = !inQuotes;
         continue;
      }
      if(inQuotes)
         continue;

      if(c == '{')
      {
         if(depth == 0)
            objStart = i;
         depth++;
      }
      else if(c == '}')
      {
         depth--;
         if(depth == 0 && objStart >= 0)
         {
            string cmdObj = StringSubstr(resp, objStart, i - objStart + 1);
            ProcessSingleCommandJson(cmdObj);
            objStart = -1;
         }
      }
      else if(c == ']' && depth == 0)
      {
         break;
      }
   }
}

//+------------------------------------------------------------------+
//| Poll /api/bridge/poll?token=...                                  |
//+------------------------------------------------------------------+
void PollPort5059Bridge()
{
   LoadAutoBridgeConfig();
   string tok = ActiveTokenClean();
   if(StringLen(tok) == 0)
   {
      g_lastBridgeStatus = "MISSING InpBridgeToken (Paste token in EA Inputs)";
      return;
   }

   if(PollFileRelayCommands())
   {
      g_lastBridgeStatus = "ONLINE via Local VPS Relay (Connected to Port 5059)";
      return;
   }

   string url = BaseUrlClean() + "/api/bridge/poll?token=" + tok;
   string headers = "Accept: application/json\r\nX-Bridge-Token: " + tok + "\r\n";
   char postData[];
   char resultData[];
   string resultHeaders = "";

   ResetLastError();
   int code = WebRequest("GET", url, headers, 3500, postData, resultData, resultHeaders);
   g_lastHttpCode = code;

   if(code == 200)
   {
      g_lastBridgeStatus = "ONLINE (Connected to Port 5059)";
      string resp = CharArrayToString(resultData, 0, WHOLE_ARRAY, CP_UTF8);
      ParseAndExecutePollResponse(resp);
   }
   else if(code == -1)
   {
      int err = GetLastError();
      if(err == 4014)
         g_lastBridgeStatus = "WEBREQUEST BLOCKED (Add " + BaseUrlClean() + " in Tools -> Options -> Expert Advisors)";
      else
         g_lastBridgeStatus = StringFormat("NETWORK ERROR (err=%d -> %s)", err, BaseUrlClean());
   }
   else if(code == 401)
   {
      g_lastBridgeStatus = "HTTP 401 INVALID BRIDGE TOKEN (Check Port 5059 Admin -> Account Settings)";
   }
   else
   {
      g_lastBridgeStatus = StringFormat("HTTP %d", code);
   }
}

//+------------------------------------------------------------------+
//| Render On-Chart Status HUD                                       |
//+------------------------------------------------------------------+
void UpdateChartHud()
{
   bool algoTerm = (bool)TerminalInfoInteger(TERMINAL_TRADE_ALLOWED);
   bool algoMql  = (bool)MQLInfoInteger(MQL_TRADE_ALLOWED);
   string algoTxt = (algoTerm && algoMql) ? "ENABLED (READY)" : "DISABLED! Click 'Algo Trading' button in MT5 toolbar!";

   string gSym = (StringLen(g_cachedGoldSym) > 0) ? g_cachedGoldSym : ResolveBrokerSymbol("XAUTUSD", "");
   string bSym = (StringLen(g_cachedBtcSym)  > 0) ? g_cachedBtcSym  : ResolveBrokerSymbol("BTCUSD", "");
   string eSym = (StringLen(g_cachedEthSym)  > 0) ? g_cachedEthSym  : ResolveBrokerSymbol("ETHUSD", "");

   string hud = StringFormat(
      "=== PORT 5059 <-> XM MT5 BRIDGE (v2.0) ===\n"
      "Bridge Status : %s\n"
      "Bridge URL    : %s\n"
      "MT5 Account   : %I64d (%s)\n"
      "Balance / Free: $%.2f / $%.2f\n"
      "Algo Trading  : %s\n"
      "Symbol Map    : Gold=%s | BTC=%s | ETH=%s\n"
      "Executed Cmds : %d",
      g_lastBridgeStatus,
      BaseUrlClean(),
      AccountInfoInteger(ACCOUNT_LOGIN),
      AccountInfoString(ACCOUNT_SERVER),
      AccountInfoDouble(ACCOUNT_BALANCE),
      AccountInfoDouble(ACCOUNT_MARGIN_FREE),
      algoTxt,
      (StringLen(gSym) > 0 ? gSym : "N/A"),
      (StringLen(bSym) > 0 ? bSym : "N/A"),
      (StringLen(eSym) > 0 ? eSym : "N/A"),
      g_totalExecCount
   );
   Comment(hud);
}

//+------------------------------------------------------------------+
//| Expert initialization                                            |
//+------------------------------------------------------------------+
int OnInit()
{
   for(int i = 0; i < 64; i++)
      g_execCmdIds[i] = "";
   for(int i = 0; i < 32; i++)
      g_closingTickets[i] = 0;

   LoadAutoBridgeConfig();
   ResolveBrokerSymbol("XAUTUSD", "");
   ResolveBrokerSymbol("BTCUSD", "");
   ResolveBrokerSymbol("ETHUSD", "");

   int pollSec = MathMax(1, InpPollSeconds);
   EventSetTimer(pollSec);

   SendHeartbeatAndSpecs();
   PollPort5059Bridge();
   UpdateChartHud();
   Print("[PORT 5059 BRIDGE] Initialized cleanly on account ", AccountInfoInteger(ACCOUNT_LOGIN));
   return(INIT_SUCCEEDED);
}

//+------------------------------------------------------------------+
//| Expert deinitialization                                          |
//+------------------------------------------------------------------+
void OnDeinit(const int reason)
{
   EventKillTimer();
   Comment("");
}

//+------------------------------------------------------------------+
//| Timer loop (1s command poll + 15s balance/spec heartbeat)        |
//+------------------------------------------------------------------+
void OnTimer()
{
   PollPort5059Bridge();
   if(TimeCurrent() - g_lastHeartbeatTs >= MathMax(5, InpHeartbeatSeconds))
      SendHeartbeatAndSpecs();
   UpdateChartHud();
}

//+------------------------------------------------------------------+
//| Instant Broker-Side SL / TP / Stopout Exit Sync                  |
//+------------------------------------------------------------------+
void OnTradeTransaction(
   const MqlTradeTransaction &trans,
   const MqlTradeRequest &request,
   const MqlTradeResult &result
)
{
   if(trans.type != TRADE_TRANSACTION_DEAL_ADD || trans.deal == 0)
      return;

   if(!HistoryDealSelect(trans.deal))
   {
      HistorySelect(TimeCurrent() - 86400, TimeCurrent() + 60);
      if(!HistoryDealSelect(trans.deal))
         return;
   }

   long entryKind = HistoryDealGetInteger(trans.deal, DEAL_ENTRY);
   if(entryKind != DEAL_ENTRY_OUT && entryKind != DEAL_ENTRY_OUT_BY && entryKind != DEAL_ENTRY_INOUT)
      return;

   ulong posId = (ulong)HistoryDealGetInteger(trans.deal, DEAL_POSITION_ID);
   if(WasTicketClosedByEA(posId))
      return;

   // Only report full close if the position is no longer open
   if(posId > 0 && PositionSelectByTicket(posId))
      return;

   string dealSym   = HistoryDealGetString(trans.deal, DEAL_SYMBOL);
   string canonSym  = BrokerToCanonicalSymbol(dealSym);
   double dealPx    = HistoryDealGetDouble(trans.deal, DEAL_PRICE);
   double dealProf  = HistoryDealGetDouble(trans.deal, DEAL_PROFIT);
   double dealComm  = HistoryDealGetDouble(trans.deal, DEAL_COMMISSION);
   double dealSwap  = HistoryDealGetDouble(trans.deal, DEAL_SWAP);
   double dealFee   = HistoryDealGetDouble(trans.deal, DEAL_FEE);
   long   dealReas  = HistoryDealGetInteger(trans.deal, DEAL_REASON);

   // Aggregate full position PnL & fees from history if multiple deals belonged to posId
   if(posId > 0 && HistorySelectByPosition(posId))
   {
      double sumProf = 0.0;
      double sumFees = 0.0;
      int nDeals = HistoryDealsTotal();
      for(int i = 0; i < nDeals; i++)
      {
         ulong d = HistoryDealGetTicket(i);
         if(d == 0)
            continue;
         sumProf += HistoryDealGetDouble(d, DEAL_PROFIT);
         sumFees += MathAbs(HistoryDealGetDouble(d, DEAL_COMMISSION))
                    + MathAbs(HistoryDealGetDouble(d, DEAL_FEE))
                    - HistoryDealGetDouble(d, DEAL_SWAP);
      }
      dealProf = sumProf;
      dealFee  = MathMax(0.0, sumFees);
   }
   else
   {
      dealFee = MathMax(0.0, MathAbs(dealComm) + MathAbs(dealFee) - dealSwap);
   }

   string exitReason = "MT5_BROKER_EXIT";
   if(dealReas == DEAL_REASON_SL)
      exitReason = "STOP_LOSS";
   else if(dealReas == DEAL_REASON_TP)
      exitReason = "TAKE_PROFIT";
   else if(dealReas == DEAL_REASON_SO)
      exitReason = "MARGIN_STOPOUT";

   int    digits = (int)SymbolInfoInteger(dealSym, SYMBOL_DIGITS);
   double bal    = AccountInfoDouble(ACCOUNT_BALANCE);
   double fMar   = AccountInfoDouble(ACCOUNT_MARGIN_FREE);
   string tok    = ActiveTokenClean();

   string rep = "{"
                + "\"bridge_token\":\"" + JsonEscape(tok) + "\","
                + "\"canonical_symbol\":\"" + JsonEscape(canonSym) + "\","
                + "\"symbol\":\"" + JsonEscape(dealSym) + "\","
                + "\"closed\":true,"
                + "\"close_price\":" + DoubleToString(dealPx, (digits > 0 ? digits : 2)) + ","
                + "\"mt5_profit_usd\":" + DoubleToString(dealProf, 2) + ","
                + "\"mt5_fee_usd\":" + DoubleToString(dealFee, 2) + ","
                + "\"reason\":\"" + JsonEscape(exitReason) + "\","
                + "\"wallet_balance_usd\":" + DoubleToString(bal, 2) + ","
                + "\"free_margin_usd\":" + DoubleToString(fMar, 2)
                + "}";
   PostBridgeReport(rep);
}
//+------------------------------------------------------------------+
