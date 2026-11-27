//+------------------------------------------------------------------+
//|  Json.mqh · minimal JSON writer/reader for the gateway protocol  |
//|                                                                  |
//|  Scope: build request objects and read back *known* response     |
//|  fields. This is not a general JSON parser and must not be used  |
//|  to interpret untrusted, deeply nested documents.                |
//+------------------------------------------------------------------+
#ifndef QUANT_JSON_MQH
#define QUANT_JSON_MQH

//--- escape a string for inclusion inside a JSON string literal
string QJsonEscape(const string value)
{
   string out = "";
   const int n = StringLen(value);
   for(int i = 0; i < n; i++)
   {
      const ushort c = StringGetCharacter(value, i);
      if(c == '"')
         out += "\\\"";
      else if(c == '\\')
         out += "\\\\";
      else if(c == '\n')
         out += "\\n";
      else if(c == '\r')
         out += "\\r";
      else if(c == '\t')
         out += "\\t";
      else if(c < 0x20)
         out += " ";             // control characters are not needed in our payloads
      else
         out += ShortToString(c);
   }
   return out;
}

//--- "key":"value"
string QStr(const string key, const string value)
{
   return "\"" + key + "\":\"" + QJsonEscape(value) + "\"";
}

//--- "key":123
string QInt(const string key, const long value)
{
   return "\"" + key + "\":" + IntegerToString(value);
}

//--- "key":123.45000  (always emitted as a fixed-point number)
string QNum(const string key, const double value, const int digits)
{
   return "\"" + key + "\":" + DoubleToString(value, digits);
}

//--- "key":true|false
string QBool(const string key, const bool value)
{
   return "\"" + key + "\":" + (value ? "true" : "false");
}

//--- Fixed point text for contract properties (tick size, volume step, ...),
//--- with trailing zeros trimmed so the Rust side parses clean decimals.
string QDecimalText(const double value, const int digits = 8)
{
   string text = DoubleToString(value, digits);
   const int dot = StringFind(text, ".");
   if(dot < 0)
      return text;
   int end = StringLen(text) - 1;
   while(end > dot + 1 && StringGetCharacter(text, end) == '0')
      end--;
   return StringSubstr(text, 0, end + 1);
}

//--- Locate "key" and return its value as text (string or bare token).
bool QGetValue(const string json, const string key, string &value)
{
   const string needle = "\"" + key + "\"";
   const int at = StringFind(json, needle);
   if(at < 0)
      return false;

   const int colon = StringFind(json, ":", at + StringLen(needle));
   if(colon < 0)
      return false;

   int i = colon + 1;
   const int n = StringLen(json);
   while(i < n)
   {
      const ushort c = StringGetCharacter(json, i);
      if(c != ' ' && c != '\t' && c != '\n' && c != '\r')
         break;
      i++;
   }
   if(i >= n)
      return false;

   if(StringGetCharacter(json, i) == '"')
   {
      const int start = i + 1;
      int j = start;
      while(j < n)
      {
         const ushort c = StringGetCharacter(json, j);
         if(c == '\\')
         {
            j += 2;
            continue;
         }
         if(c == '"')
            break;
         j++;
      }
      if(j >= n)
         return false;
      value = StringSubstr(json, start, j - start);
      return true;
   }

   int j = i;
   while(j < n)
   {
      const ushort c = StringGetCharacter(json, j);
      if(c == ',' || c == '}' || c == ']' || c == ' ' || c == '\n' || c == '\r')
         break;
      j++;
   }
   value = StringSubstr(json, i, j - i);
   return (StringLen(value) > 0);
}

bool QGetString(const string json, const string key, string &value)
{
   string raw = "";
   if(!QGetValue(json, key, raw))
      return false;
   value = raw;
   return true;
}

bool QGetDouble(const string json, const string key, double &value)
{
   string raw = "";
   if(!QGetValue(json, key, raw))
      return false;
   value = StringToDouble(raw);
   return true;
}

bool QGetLong(const string json, const string key, long &value)
{
   string raw = "";
   if(!QGetValue(json, key, raw))
      return false;
   value = StringToInteger(raw);
   return true;
}

bool QGetBool(const string json, const string key, bool &value)
{
   string raw = "";
   if(!QGetValue(json, key, raw))
      return false;
   value = (raw == "true" || raw == "1");
   return true;
}

#endif // QUANT_JSON_MQH
