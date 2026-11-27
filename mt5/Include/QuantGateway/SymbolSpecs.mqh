//+------------------------------------------------------------------+
//|  SymbolSpecs.mqh · broker contract specifications and quotes     |
//|                                                                  |
//|  Nothing here is hard-coded per symbol: every value comes from   |
//|  the terminal. XAUUSD is a broker-specific gold CFD/spot         |
//|  contract and is handled exactly like any other symbol with its  |
//|  own tick size, contract size and tick value.                    |
//+------------------------------------------------------------------+
#ifndef QUANT_SYMBOLS_MQH
#define QUANT_SYMBOLS_MQH

//--- epoch nanoseconds from the broker's millisecond tick stamp
long QTickNs(const MqlTick &tick)
{
   return (long)tick.time_msc * 1000000;
}

//--- epoch nanoseconds with second precision (for messages without a tick)
long QNowNs()
{
   return (long)TimeGMT() * 1000000000;
}

//--- "symbol_spec" message, reflecting SymbolInfoDouble/Integer exactly
string QBuildSymbolSpec(const string symbol, const bool depth_available)
{
   const int digits = (int)SymbolInfoInteger(symbol, SYMBOL_DIGITS);
   const double tick_size = SymbolInfoDouble(symbol, SYMBOL_TRADE_TICK_SIZE);
   const double point = SymbolInfoDouble(symbol, SYMBOL_POINT);
   const double contract = SymbolInfoDouble(symbol, SYMBOL_TRADE_CONTRACT_SIZE);
   const double tick_value = SymbolInfoDouble(symbol, SYMBOL_TRADE_TICK_VALUE);
   const double vol_min = SymbolInfoDouble(symbol, SYMBOL_VOLUME_MIN);
   const double vol_max = SymbolInfoDouble(symbol, SYMBOL_VOLUME_MAX);
   const double vol_step = SymbolInfoDouble(symbol, SYMBOL_VOLUME_STEP);

   string spec = "{";
   spec += QStr("symbol", symbol) + ",";
   spec += QInt("digits", digits) + ",";
   spec += QStr("point", QDecimalText(point, 10)) + ",";
   spec += QStr("tick_size", QDecimalText(tick_size, 10)) + ",";
   spec += QStr("contract_size", QDecimalText(contract, 8)) + ",";
   spec += QStr("tick_value", QDecimalText(tick_value, 8)) + ",";
   spec += QStr("min_volume", QDecimalText(vol_min, 8)) + ",";
   spec += QStr("max_volume", QDecimalText(vol_max, 8)) + ",";
   spec += QStr("volume_step", QDecimalText(vol_step, 8)) + ",";
   spec += QStr("account_currency", AccountInfoString(ACCOUNT_CURRENCY)) + ",";
   spec += QBool("depth_available", depth_available) + ",";
   spec += QStr("broker", AccountInfoString(ACCOUNT_COMPANY)) + ",";
   spec += QStr("description", SymbolInfoString(symbol, SYMBOL_DESCRIPTION)) + ",";
   spec += QInt("captured_time_ns", QNowNs());
   spec += "}";

   return "{" + QStr("msg_type", "symbol_spec") + "," +
          QInt("schema_version", 1) + "," +
          "\"spec\":" + spec + "}";
}

//--- "quote" message from a tick
string QBuildQuote(const string symbol, const MqlTick &tick)
{
   const int digits = (int)SymbolInfoInteger(symbol, SYMBOL_DIGITS);

   string msg = "{";
   msg += QStr("msg_type", "quote") + ",";
   msg += QInt("schema_version", 1) + ",";
   msg += QStr("symbol", symbol) + ",";
   msg += QNum("bid", tick.bid, digits) + ",";
   msg += QNum("ask", tick.ask, digits) + ",";
   if(tick.last > 0.0)
      msg += QNum("last", tick.last, digits) + ",";
   if(tick.volume > 0)
      msg += QInt("tick_volume", (long)tick.volume) + ",";
   msg += QInt("source_time_ns", QTickNs(tick));
   msg += "}";
   return msg;
}

//--- "book_unavailable": an explicit statement that the broker publishes no depth
string QBuildBookUnavailable(const string symbol, const string reason)
{
   return "{" + QStr("msg_type", "book_unavailable") + "," +
          QInt("schema_version", 1) + "," +
          QStr("symbol", symbol) + "," +
          QStr("reason", reason) + "," +
          QInt("source_time_ns", QNowNs()) + "}";
}

//--- "book_snapshot" from MarketBookGet, capped at max_levels per side
string QBuildBookSnapshot(const string symbol, const MqlBookInfo &levels[],
                          const int max_levels, ulong &snapshot_id)
{
   const int digits = (int)SymbolInfoInteger(symbol, SYMBOL_DIGITS);
   snapshot_id++;

   string book = "{";
   book += QStr("symbol", symbol) + ",";
   book += QStr("status", "AVAILABLE") + ",";
   book += QInt("snapshot_id", (long)snapshot_id) + ",";
   book += QInt("source_time_ns", QNowNs()) + ",";

   string entries = "";
   int bid_level = 0;
   int ask_level = 0;
   const int total = ArraySize(levels);
   for(int i = 0; i < total; i++)
   {
      if(levels[i].type == BOOK_TYPE_BUY)
      {
         if(bid_level >= max_levels)
            continue;
         if(StringLen(entries) > 0)
            entries += ",";
         entries += "{" + QInt("side", 0) + "," + QInt("level", bid_level) + "," +
                    QNum("price", levels[i].price, digits) + "," +
                    QNum("quantity", (double)levels[i].volume, 2) + "}";
         bid_level++;
      }
      else if(levels[i].type == BOOK_TYPE_SELL)
      {
         if(ask_level >= max_levels)
            continue;
         if(StringLen(entries) > 0)
            entries += ",";
         entries += "{" + QInt("side", 1) + "," + QInt("level", ask_level) + "," +
                    QNum("price", levels[i].price, digits) + "," +
                    QNum("quantity", (double)levels[i].volume, 2) + "}";
         ask_level++;
      }
   }

   book += "\"levels\":[" + entries + "]";
   book += "}";

   return "{" + QStr("msg_type", "book_snapshot") + "," +
          QInt("schema_version", 1) + "," +
          "\"snapshot\":" + book + "}";
}

//--- heartbeat message carrying the EA's own send/failure counters
string QBuildHeartbeat(const ulong sent, const ulong dropped)
{
   return "{" + QStr("msg_type", "heartbeat") + "," +
          QInt("schema_version", 1) + "," +
          QInt("client_time_ns", QNowNs()) + "," +
          QInt("events_sent", (long)sent) + "," +
          QInt("events_dropped", (long)dropped) + "}";
}

//--- choose a filling mode the broker actually supports for this symbol
ENUM_ORDER_TYPE_FILLING QFillingMode(const string symbol)
{
   const long modes = SymbolInfoInteger(symbol, SYMBOL_FILLING_MODE);
   if((modes & SYMBOL_FILLING_FOK) != 0)
      return ORDER_FILLING_FOK;
   if((modes & SYMBOL_FILLING_IOC) != 0)
      return ORDER_FILLING_IOC;
   return ORDER_FILLING_RETURN;
}

//--- round a requested volume down to the broker's step grid
double QNormalizeVolume(const string symbol, const double desired)
{
   const double vol_min = SymbolInfoDouble(symbol, SYMBOL_VOLUME_MIN);
   const double vol_max = SymbolInfoDouble(symbol, SYMBOL_VOLUME_MAX);
   const double vol_step = SymbolInfoDouble(symbol, SYMBOL_VOLUME_STEP);
   if(vol_step <= 0.0 || desired <= 0.0)
      return 0.0;

   double volume = MathMin(desired, vol_max);
   volume = MathFloor(volume / vol_step + 1e-9) * vol_step;
   volume = NormalizeDouble(volume, 8);
   if(volume < vol_min)
      return 0.0;
   return volume;
}

#endif // QUANT_SYMBOLS_MQH
