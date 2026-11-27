//+------------------------------------------------------------------+
//|  Execution.mqh · order submission for an approved proposal       |
//|                                                                  |
//|  THIS IS THE ONLY PLACE IN THE EA THAT CAN PLACE AN ORDER.       |
//|                                                                  |
//|  The EA does not decide anything. It receives a request that     |
//|  carries a proposal_id, a proposal_hash and an idempotency key,  |
//|  re-validates the parts only the terminal knows (symbol          |
//|  availability, volume grid, margin, expiry) and submits it.      |
//|  Execution is disabled unless InpEnableExecution is true.        |
//|                                                                  |
//|  Every rejection produces an explicit report with a reason, so   |
//|  the Rust audit trail never has to guess why nothing happened.   |
//+------------------------------------------------------------------+
#ifndef QUANT_EXECUTION_MQH
#define QUANT_EXECUTION_MQH

#define Q_IDEMPOTENCY_RING 32

struct QExecRequest
{
   string proposal_id;
   string idempotency_key;
   string symbol;
   string direction;
   string volume;
   string stop_loss;
   string take_profit;
   string proposal_hash;
   long   deviation_points;
   long   expires_at_ns;
};

//--- ring buffer of recently submitted idempotency keys
string g_q_seen_keys[Q_IDEMPOTENCY_RING];
int    g_q_seen_pos = 0;

bool QSeenKey(const string key)
{
   for(int i = 0; i < Q_IDEMPOTENCY_RING; i++)
      if(g_q_seen_keys[i] == key)
         return true;
   return false;
}

void QRememberKey(const string key)
{
   g_q_seen_keys[g_q_seen_pos] = key;
   g_q_seen_pos = (g_q_seen_pos + 1) % Q_IDEMPOTENCY_RING;
}

bool QParseExecRequest(const string json, QExecRequest &req)
{
   req.proposal_id = "";
   req.idempotency_key = "";
   req.symbol = "";
   req.direction = "";
   req.volume = "";
   req.stop_loss = "";
   req.take_profit = "";
   req.proposal_hash = "";
   req.deviation_points = 0;
   req.expires_at_ns = 0;

   if(!QGetString(json, "proposal_id", req.proposal_id))
      return false;
   QGetString(json, "idempotency_key", req.idempotency_key);
   QGetString(json, "symbol", req.symbol);
   QGetString(json, "direction", req.direction);
   QGetString(json, "volume", req.volume);
   QGetString(json, "stop_loss", req.stop_loss);
   QGetString(json, "take_profit", req.take_profit);
   QGetString(json, "proposal_hash", req.proposal_hash);
   QGetLong(json, "deviation_points", req.deviation_points);
   QGetLong(json, "expires_at_ns", req.expires_at_ns);
   return (StringLen(req.proposal_id) > 0);
}

string QBuildExecReport(const QExecRequest &req, const string status, const long retcode,
                        const string reason, const ulong order_ticket, const ulong deal_ticket,
                        const ulong position_ticket, const double requested_volume,
                        const double filled_volume, const double executed_price,
                        const double slippage_points, const long submitted_ns,
                        const long ack_ns, const long fill_ns)
{
   string report = "{";
   report += QStr("proposal_id", req.proposal_id) + ",";
   report += QStr("idempotency_key", req.idempotency_key) + ",";
   report += QInt("mt5_order_ticket", (long)order_ticket) + ",";
   report += QInt("mt5_deal_ticket", (long)deal_ticket) + ",";
   report += QInt("mt5_position_ticket", (long)position_ticket) + ",";
   report += QStr("requested_volume", QDecimalText(requested_volume, 8)) + ",";
   report += QStr("filled_volume", QDecimalText(filled_volume, 8)) + ",";
   report += QStr("executed_price", QDecimalText(executed_price, 8)) + ",";
   report += QStr("slippage_points", QDecimalText(slippage_points, 8)) + ",";
   report += QStr("commission", "0") + ",";          // filled in from the deal history when available
   report += QStr("status", status) + ",";
   report += QInt("submitted_time_ns", submitted_ns) + ",";
   report += QInt("ack_time_ns", ack_ns) + ",";
   report += QInt("fill_time_ns", fill_ns) + ",";
   report += QStr("rejection_reason", reason) + ",";
   report += QInt("return_code", retcode);
   report += "}";

   return "{" + QStr("msg_type", "execution_report") + "," +
          QInt("schema_version", 1) + "," +
          "\"report\":" + report + "}";
}

//--- Submit an execution request. Returns true when a report was produced.
bool QHandleExecutionRequest(const string json, const bool execution_enabled,
                             const ulong magic, const int max_deviation_points,
                             string &report_json)
{
   report_json = "";

   QExecRequest req;
   if(!QParseExecRequest(json, req))
   {
      Print("[quant] execution_request without a proposal_id was ignored");
      return false;
   }

   const long now_ns = QNowNs();
   const double requested_volume = StringToDouble(req.volume);

   //--- Fail closed on every guard before touching the terminal.
   if(!execution_enabled)
   {
      report_json = QBuildExecReport(req, "REJECTED", 0,
                                     "execution_disabled_in_gateway", 0, 0, 0,
                                     requested_volume, 0, 0, 0, now_ns, now_ns, 0);
      return true;
   }
   if(StringLen(req.proposal_hash) == 0)
   {
      report_json = QBuildExecReport(req, "REJECTED", 0, "missing_proposal_hash",
                                     0, 0, 0, requested_volume, 0, 0, 0,
                                     now_ns, now_ns, 0);
      return true;
   }
   if(StringLen(req.idempotency_key) == 0)
   {
      report_json = QBuildExecReport(req, "REJECTED", 0, "missing_idempotency_key",
                                     0, 0, 0, requested_volume, 0, 0, 0,
                                     now_ns, now_ns, 0);
      return true;
   }
   if(QSeenKey(req.idempotency_key))
   {
      report_json = QBuildExecReport(req, "REJECTED", 0, "duplicate_idempotency_key",
                                     0, 0, 0, requested_volume, 0, 0, 0,
                                     now_ns, now_ns, 0);
      return true;
   }
   if(req.expires_at_ns > 0 && now_ns >= req.expires_at_ns)
   {
      report_json = QBuildExecReport(req, "EXPIRED", 0, "proposal_expired",
                                     0, 0, 0, requested_volume, 0, 0, 0,
                                     now_ns, now_ns, 0);
      return true;
   }
   if(!SymbolSelect(req.symbol, true))
   {
      report_json = QBuildExecReport(req, "REJECTED", 0, "symbol_not_available",
                                     0, 0, 0, requested_volume, 0, 0, 0,
                                     now_ns, now_ns, 0);
      return true;
   }

   const double volume = QNormalizeVolume(req.symbol, requested_volume);
   if(volume <= 0.0)
   {
      report_json = QBuildExecReport(req, "REJECTED", 0, "volume_below_broker_minimum",
                                     0, 0, 0, requested_volume, 0, 0, 0,
                                     now_ns, now_ns, 0);
      return true;
   }

   const bool is_long = (req.direction == "LONG");
   MqlTick tick;
   if(!SymbolInfoTick(req.symbol, tick))
   {
      report_json = QBuildExecReport(req, "REJECTED", 0, "no_current_tick",
                                     0, 0, 0, requested_volume, 0, 0, 0,
                                     now_ns, now_ns, 0);
      return true;
   }

   MqlTradeRequest request;
   MqlTradeResult  result;
   ZeroMemory(request);
   ZeroMemory(result);

   request.action = TRADE_ACTION_DEAL;
   request.symbol = req.symbol;
   request.volume = volume;
   request.type = (is_long ? ORDER_TYPE_BUY : ORDER_TYPE_SELL);
   request.price = (is_long ? tick.ask : tick.bid);
   request.sl = StringToDouble(req.stop_loss);
   request.tp = (StringLen(req.take_profit) > 0 ? StringToDouble(req.take_profit) : 0.0);
   long deviation = req.deviation_points;
   if(deviation < 0)
      deviation = 0;
   if(deviation > (long)max_deviation_points)
      deviation = (long)max_deviation_points;
   request.deviation = (uint)deviation;
   request.magic = magic;
   request.type_filling = QFillingMode(req.symbol);
   request.comment = "quant:" + StringSubstr(req.proposal_id, 0, 8);

   MqlTradeCheckResult check;
   ZeroMemory(check);
   if(!OrderCheck(request, check))
   {
      report_json = QBuildExecReport(req, "REJECTED", (long)check.retcode,
                                     "order_check_failed:" + IntegerToString((int)check.retcode),
                                     0, 0, 0, requested_volume, 0, 0, 0,
                                     now_ns, now_ns, 0);
      return true;
   }

   const long submitted_ns = QNowNs();
   if(!OrderSend(request, result))
   {
      report_json = QBuildExecReport(req, "REJECTED", (long)result.retcode,
                                     "order_send_failed:" + IntegerToString((int)result.retcode),
                                     0, 0, 0, requested_volume, 0, 0, 0,
                                     submitted_ns, QNowNs(), 0);
      return true;
   }

   const long ack_ns = QNowNs();
   const bool accepted = (result.retcode == TRADE_RETCODE_DONE ||
                          result.retcode == TRADE_RETCODE_PLACED ||
                          result.retcode == TRADE_RETCODE_DONE_PARTIAL);

   if(!accepted)
   {
      report_json = QBuildExecReport(req, "REJECTED", (long)result.retcode,
                                     "broker_rejected:" + IntegerToString((int)result.retcode),
                                     0, 0, 0, requested_volume, 0, 0, 0,
                                     submitted_ns, ack_ns, 0);
      return true;
   }

   const double filled = (result.volume > 0.0 ? result.volume : volume);
   const double executed = (result.price > 0.0 ? result.price : request.price);
   const double point = SymbolInfoDouble(req.symbol, SYMBOL_POINT);
   const double slippage = (point > 0.0 ? (executed - request.price) / point : 0.0);
   const string status = (filled + 1e-9 < volume ? "PARTIAL" : "FILLED");

   QRememberKey(req.idempotency_key);

   report_json = QBuildExecReport(req, status, (long)result.retcode, "",
                                  result.order, result.deal, 0,
                                  requested_volume, filled, executed, slippage,
                                  submitted_ns, ack_ns, QNowNs());
   const int symbol_digits = (int)SymbolInfoInteger(req.symbol, SYMBOL_DIGITS);
   PrintFormat("[quant] %s %s %s %.2f @ %s (order %I64u, retcode %d)",
               status, req.direction, req.symbol, filled,
               DoubleToString(executed, symbol_digits), result.order, result.retcode);
   return true;
}

#endif // QUANT_EXECUTION_MQH
