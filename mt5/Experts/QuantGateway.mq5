//+------------------------------------------------------------------+
//|                                              QuantGateway.mq5    |
//|                                                                  |
//|  Forex Quant · MetaTrader 5 gateway                              |
//|                                                                  |
//|  This Expert Advisor is a TRANSPORT AND SAMPLING LAYER.          |
//|  It contains no forecasting, no position sizing and no risk      |
//|  logic. It samples the terminal, streams events to the Rust      |
//|  backend over an authenticated loopback TCP connection and,       |
//|  when explicitly enabled, submits orders that the backend has    |
//|  already approved.                                               |
//|                                                                  |
//|  Notes that matter operationally:                                |
//|   · OnTick() is chart-scoped, so the configured symbol set is    |
//|     polled with SymbolInfoTick() on a millisecond timer.         |
//|   · Market depth is broker-dependent. If MarketBookAdd fails the |
//|     EA reports UNAVAILABLE explicitly; it never invents levels.  |
//|   · The shared secret is an input, never logged and never sent.  |
//+------------------------------------------------------------------+
#property copyright "forex-quant"
#property version   "1.00"
#property description "MT5 market-data and execution gateway for the Rust quant backend."

#include <QuantGateway/Json.mqh>
#include <QuantGateway/Auth.mqh>
#include <QuantGateway/Transport.mqh>
#include <QuantGateway/SymbolSpecs.mqh>
#include <QuantGateway/Execution.mqh>

//--- inputs ---------------------------------------------------------
input group "Connection"
input string InpBridgeHost        = "127.0.0.1";   // bridge host (loopback)
input uint   InpBridgePort        = 5555;          // bridge port
input string InpAuthSecret        = "";            // shared secret (matches QUANT_GATEWAY_SECRET)
input string InpAccountAlias      = "acct-main";   // internal alias, never the broker login
input int    InpConnectTimeoutMs  = 3000;          // TCP connect timeout

input group "Market data"
input string InpSymbols           = "EURUSD,GBPUSD,USDJPY,XAUUSD";
input bool   InpSubscribeDepth    = true;          // subscribe to market depth where available
input int    InpMaxBookLevels     = 20;            // levels per side (max 20)
input int    InpTimerMs           = 100;           // polling timer, milliseconds
input int    InpHeartbeatMs       = 2000;          // heartbeat interval
input int    InpMaxMessagesPerTick = 200;          // inbound message budget per poll

input group "Execution (Phase 6 · disabled by default)"
input bool   InpEnableExecution   = false;         // requires a working approval + risk path first
input ulong  InpMagic             = 20261127;      // order magic number
input int    InpMaxDeviationPoints = 20;           // hard ceiling on allowed slippage

//--- state ----------------------------------------------------------
enum EQState
{
   QSTATE_DISCONNECTED = 0,
   QSTATE_HELLO_SENT   = 1,
   QSTATE_AUTH_SENT    = 2,
   QSTATE_READY        = 3
};

CTransport   g_transport;
EQState      g_state = QSTATE_DISCONNECTED;

string       g_symbols[];
bool         g_depth_subscribed[];
double       g_last_bid[];
double       g_last_ask[];
long         g_last_msc[];

ulong        g_events_sent = 0;
ulong        g_events_dropped = 0;
ulong        g_book_snapshot_id = 0;

uint         g_last_heartbeat_ms = 0;
uint         g_next_connect_ms = 0;
string       g_pending_nonce = "";

//+------------------------------------------------------------------+
//| Utilities                                                        |
//+------------------------------------------------------------------+
int SplitSymbols(const string csv, string &out[])
{
   string parts[];
   const int count = StringSplit(csv, (ushort)',', parts);
   ArrayResize(out, 0);
   int kept = 0;
   for(int i = 0; i < count; i++)
   {
      string symbol = parts[i];
      StringTrimLeft(symbol);
      StringTrimRight(symbol);
      StringToUpper(symbol);
      if(StringLen(symbol) == 0)
         continue;
      if(!SymbolSelect(symbol, true))
      {
         PrintFormat("[quant] symbol %s is not available at this broker; skipped", symbol);
         continue;
      }
      ArrayResize(out, kept + 1);
      out[kept] = symbol;
      kept++;
   }
   return kept;
}

int SymbolIndex(const string symbol)
{
   for(int i = 0; i < ArraySize(g_symbols); i++)
      if(g_symbols[i] == symbol)
         return i;
   return -1;
}

void ResetConnectionState(const string reason)
{
   if(g_state != QSTATE_DISCONNECTED)
      PrintFormat("[quant] gateway disconnected (%s)", reason);
   g_state = QSTATE_DISCONNECTED;
   g_transport.Disconnect();
   g_pending_nonce = "";
   //--- back off a little before retrying so a dead bridge is not hammered
   g_next_connect_ms = GetTickCount() + 1000;
}

//+------------------------------------------------------------------+
//| Outbound messages                                                |
//+------------------------------------------------------------------+
bool SendLineCounted(const string line)
{
   if(!g_transport.SendLine(line))
   {
      g_events_dropped++;
      ResetConnectionState("send failed: " + g_transport.LastError());
      return false;
   }
   g_events_sent++;
   return true;
}

void SendHello()
{
   string hello = "{";
   hello += QStr("msg_type", "hello") + ",";
   hello += QInt("schema_version", 1) + ",";
   hello += QStr("client_name", "QuantGateway.mq5") + ",";
   hello += QStr("client_version", "1.00") + ",";
   hello += QStr("account_alias", InpAccountAlias) + ",";
   hello += QStr("codec", "json");
   hello += "}";
   SendLineCounted(hello);
}

void SendAuth(const string nonce_hex)
{
   string mac = "";
   if(!QAuthMac(InpAuthSecret, nonce_hex, mac))
   {
      Print("[quant] cannot compute the authentication MAC (CryptEncode failure)");
      ResetConnectionState("auth mac failure");
      return;
   }
   string auth = "{";
   auth += QStr("msg_type", "auth") + ",";
   auth += QInt("schema_version", 1) + ",";
   auth += QStr("nonce_hex", nonce_hex) + ",";
   auth += QStr("hmac_sha256_hex", mac);
   auth += "}";
   SendLineCounted(auth);
}

void SendInitialState()
{
   for(int i = 0; i < ArraySize(g_symbols); i++)
   {
      const string symbol = g_symbols[i];

      bool depth_available = false;
      if(InpSubscribeDepth)
      {
         if(MarketBookAdd(symbol))
            depth_available = true;
         else
            PrintFormat("[quant] MarketBookAdd(%s) failed; reporting depth as unavailable", symbol);
      }

      g_depth_subscribed[i] = depth_available;

      if(!SendLineCounted(QBuildSymbolSpec(symbol, depth_available)))
         return;

      if(!depth_available)
      {
         const string reason = (InpSubscribeDepth ? "market_book_add_failed" : "depth_disabled_by_config");
         if(!SendLineCounted(QBuildBookUnavailable(symbol, reason)))
            return;
      }
   }
   PrintFormat("[quant] gateway ready: %d symbols, execution %s",
               ArraySize(g_symbols), InpEnableExecution ? "ENABLED" : "disabled");
}

//+------------------------------------------------------------------+
//| Inbound messages                                                 |
//+------------------------------------------------------------------+
void HandleMessage(const string line)
{
   string msg_type = "";
   if(!QGetString(line, "msg_type", msg_type))
   {
      Print("[quant] inbound message without msg_type; ignored");
      return;
   }

   if(msg_type == "challenge")
   {
      string nonce = "";
      if(!QGetString(line, "nonce_hex", nonce))
      {
         ResetConnectionState("challenge without nonce");
         return;
      }
      g_pending_nonce = nonce;
      g_state = QSTATE_AUTH_SENT;
      SendAuth(nonce);
      return;
   }

   if(msg_type == "auth_ok")
   {
      g_state = QSTATE_READY;
      SendInitialState();
      return;
   }

   if(msg_type == "auth_failed")
   {
      string reason = "";
      QGetString(line, "reason", reason);
      PrintFormat("[quant] authentication REFUSED (%s): check InpAuthSecret against QUANT_GATEWAY_SECRET",
                  reason);
      g_next_connect_ms = GetTickCount() + 5000;
      ResetConnectionState("auth refused");
      return;
   }

   if(msg_type == "protocol_error")
   {
      string message = "";
      QGetString(line, "message", message);
      long code = 0;
      QGetLong(line, "code", code);
      PrintFormat("[quant] protocol error %I64d: %s", code, message);
      if(code == 426)
         ResetConnectionState("unsupported protocol version");
      return;
   }

   if(msg_type == "ack")
   {
      string status = "";
      QGetString(line, "status", status);
      if(status != "ok")
      {
         string detail = "";
         QGetString(line, "detail", detail);
         PrintFormat("[quant] backend rejected a message (%s): %s", status, detail);
      }
      return;
   }

   if(msg_type == "ping")
      return;

   if(msg_type == "bye")
   {
      ResetConnectionState("backend said goodbye");
      return;
   }

   if(msg_type == "execution_request")
   {
      string report = "";
      if(QHandleExecutionRequest(line, InpEnableExecution, InpMagic,
                                 InpMaxDeviationPoints, report) && StringLen(report) > 0)
         SendLineCounted(report);
      return;
   }

   PrintFormat("[quant] unhandled message type `%s`", msg_type);
}

void ProcessIncoming()
{
   if(!g_transport.IsConnected())
      return;

   if(!g_transport.Pump())
      return;

   string line = "";
   int budget = InpMaxMessagesPerTick;
   while(budget-- > 0 && g_transport.NextLine(line))
   {
      HandleMessage(line);
      if(!g_transport.IsConnected())
         break;
   }
}

//+------------------------------------------------------------------+
//| Sampling                                                         |
//+------------------------------------------------------------------+
void PollSymbols()
{
   for(int i = 0; i < ArraySize(g_symbols); i++)
   {
      MqlTick tick;
      if(!SymbolInfoTick(g_symbols[i], tick))
         continue;

      //--- only forward genuine changes: identical (msc, bid, ask) is not news
      if(tick.time_msc == g_last_msc[i] &&
         tick.bid == g_last_bid[i] &&
         tick.ask == g_last_ask[i])
         continue;

      g_last_msc[i] = tick.time_msc;
      g_last_bid[i] = tick.bid;
      g_last_ask[i] = tick.ask;

      if(tick.bid <= 0.0 || tick.ask <= 0.0 || tick.ask <= tick.bid)
      {
         g_events_dropped++;
         continue;                       //--- never send an impossible quote
      }

      if(!SendLineCounted(QBuildQuote(g_symbols[i], tick)))
         return;
   }
}

//+------------------------------------------------------------------+
//| Terminal events                                                  |
//+------------------------------------------------------------------+
int OnInit()
{
   if(StringLen(InpAuthSecret) < 16)
   {
      Print("[quant] InpAuthSecret must be set (>= 16 characters) and match QUANT_GATEWAY_SECRET");
      return INIT_PARAMETERS_INCORRECT;
   }
   if(StringLen(InpBridgeHost) == 0 || InpBridgePort == 0)
   {
      Print("[quant] InpBridgeHost/InpBridgePort are not configured");
      return INIT_PARAMETERS_INCORRECT;
   }
   if(!g_transport.Configure(InpBridgeHost, InpBridgePort, (uint)InpConnectTimeoutMs))
   {
      Print("[quant] transport configuration is invalid");
      return INIT_PARAMETERS_INCORRECT;
   }

   const int symbols = SplitSymbols(InpSymbols, g_symbols);
   if(symbols == 0)
   {
      Print("[quant] no usable symbols configured");
      return INIT_PARAMETERS_INCORRECT;
   }

   ArrayResize(g_depth_subscribed, symbols);
   ArrayResize(g_last_bid, symbols);
   ArrayResize(g_last_ask, symbols);
   ArrayResize(g_last_msc, symbols);
   for(int i = 0; i < symbols; i++)
   {
      g_depth_subscribed[i] = false;
      g_last_bid[i] = 0.0;
      g_last_ask[i] = 0.0;
      g_last_msc[i] = 0;
   }

   for(int i = 0; i < Q_IDEMPOTENCY_RING; i++)
      g_q_seen_keys[i] = "";

   EventSetMillisecondTimer((int)MathMax(InpTimerMs, 20));

   PrintFormat("[quant] QuantGateway started · bridge %s:%u · account alias %s",
               InpBridgeHost, InpBridgePort, InpAccountAlias);
   if(InpEnableExecution)
      Print("[quant] WARNING: order execution is ENABLED. The approval and risk layers must be live.");

   return INIT_SUCCEEDED;
}

void OnDeinit(const int reason)
{
   EventKillTimer();

   if(g_transport.IsConnected())
   {
      g_transport.SendLine("{" + QStr("msg_type", "bye") + "," +
                           QStr("reason", "expert_removed") + "}");
      g_transport.Disconnect();
   }

   for(int i = 0; i < ArraySize(g_symbols); i++)
   {
      if(g_depth_subscribed[i])
         MarketBookRelease(g_symbols[i]);
   }

   PrintFormat("[quant] QuantGateway stopped (reason %d) · sent %I64u · dropped %I64u",
               reason, g_events_sent, g_events_dropped);
}

void OnTick()
{
   //--- the chart symbol usually ticks faster than the polling timer
   if(g_state == QSTATE_READY)
   {
      ProcessIncoming();
      PollSymbols();
   }
}

void OnTimer()
{
   if(g_state == QSTATE_DISCONNECTED)
   {
      if(GetTickCount() < g_next_connect_ms)
         return;

      g_next_connect_ms = GetTickCount() + 1000;
      if(!g_transport.Connect())
      {
         PrintFormat("[quant] cannot reach the bridge: %s", g_transport.LastError());
         return;
      }
      SendHello();
      g_state = QSTATE_HELLO_SENT;
      g_last_heartbeat_ms = GetTickCount();
      return;
   }

   ProcessIncoming();

   if(g_state != QSTATE_READY)
      return;

   PollSymbols();

   if(GetTickCount() - g_last_heartbeat_ms >= (uint)InpHeartbeatMs)
   {
      g_last_heartbeat_ms = GetTickCount();
      SendLineCounted(QBuildHeartbeat(g_events_sent, g_events_dropped));
   }
}

void OnBookEvent(const string &symbol)
{
   if(g_state != QSTATE_READY)
      return;

   const int index = SymbolIndex(symbol);
   if(index < 0)
      return;

   MqlBookInfo book[];
   if(!MarketBookGet(symbol, book) || ArraySize(book) == 0)
   {
      SendLineCounted(QBuildBookUnavailable(symbol, "market_book_get_failed"));
      return;
   }

   const int levels = (int)MathMax(1, MathMin(InpMaxBookLevels, 20));
   SendLineCounted(QBuildBookSnapshot(symbol, book, levels, g_book_snapshot_id));
}

void OnTradeTransaction(const MqlTradeTransaction &trans,
                        const MqlTradeRequest &request,
                        const MqlTradeResult &result)
{
   //--- Phase 1 only records; the authoritative execution record is produced by
   //--- the execution report and reconciled by the Rust execution engine.
   if(trans.type == TRADE_TRANSACTION_DEAL_ADD)
   {
      PrintFormat("[quant] deal added · order %I64u · deal %I64u · symbol %s · volume %.2f",
                  trans.order, trans.deal, trans.symbol, trans.volume);
   }
}
//+------------------------------------------------------------------+
