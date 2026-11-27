//+------------------------------------------------------------------+
//|  Auth.mqh · HMAC-SHA256 challenge/response for the local gateway |
//|                                                                  |
//|  The EA proves knowledge of a shared secret without sending it:  |
//|      mac = HMAC-SHA256(secret, "QUANT1|" + nonce_hex)            |
//|  The nonce is single use and short lived; the MAC is never       |
//|  logged. MQL5 has no built-in HMAC, so it is assembled from      |
//|  CryptEncode(CRYPT_HASH_SHA256) with the standard ipad/opad      |
//|  construction.                                                   |
//+------------------------------------------------------------------+
#ifndef QUANT_AUTH_MQH
#define QUANT_AUTH_MQH

#define Q_HMAC_BLOCK_SIZE 64

//--- raw SHA-256 of a byte array
bool QSha256(const uchar &data[], uchar &hash[])
{
   uchar empty_key[];
   ArrayResize(empty_key, 0);
   const int written = CryptEncode(CRYPT_HASH_SHA256, data, empty_key, hash);
   return (written > 0 && ArraySize(hash) == 32);
}

//--- UTF-8 bytes of a string, without the terminating null
bool QStringToBytes(const string value, uchar &bytes[])
{
   uchar buffer[];
   const int n = StringToCharArray(value, buffer, 0, WHOLE_ARRAY, CP_UTF8);
   if(n <= 0)
   {
      ArrayResize(bytes, 0);
      return true;
   }
   int size = ArraySize(buffer);
   if(size > 0 && buffer[size - 1] == 0)
      size--;
   ArrayResize(bytes, size);
   if(size > 0)
      ArrayCopy(bytes, buffer, 0, 0, size);
   return true;
}

string QHexEncode(const uchar &data[])
{
   string hex = "";
   const int n = ArraySize(data);
   for(int i = 0; i < n; i++)
      hex += StringFormat("%02x", (int)data[i]);
   return hex;
}

//--- HMAC-SHA256 over bytes
bool QHmacSha256(const uchar &key[], const uchar &message[], uchar &mac[])
{
   uchar block[];
   ArrayResize(block, Q_HMAC_BLOCK_SIZE);
   ArrayInitialize(block, 0);

   if(ArraySize(key) > Q_HMAC_BLOCK_SIZE)
   {
      uchar hashed_key[];
      if(!QSha256(key, hashed_key))
         return false;
      ArrayCopy(block, hashed_key, 0, 0, ArraySize(hashed_key));
   }
   else
   {
      if(ArraySize(key) > 0)
         ArrayCopy(block, key, 0, 0, ArraySize(key));
   }

   uchar inner_pad[];
   uchar outer_pad[];
   ArrayResize(inner_pad, Q_HMAC_BLOCK_SIZE);
   ArrayResize(outer_pad, Q_HMAC_BLOCK_SIZE);
   for(int i = 0; i < Q_HMAC_BLOCK_SIZE; i++)
   {
      inner_pad[i] = (uchar)(block[i] ^ 0x36);
      outer_pad[i] = (uchar)(block[i] ^ 0x5C);
   }

   uchar inner_input[];
   const int message_size = ArraySize(message);
   ArrayResize(inner_input, Q_HMAC_BLOCK_SIZE + message_size);
   ArrayCopy(inner_input, inner_pad, 0, 0, Q_HMAC_BLOCK_SIZE);
   if(message_size > 0)
      ArrayCopy(inner_input, message, Q_HMAC_BLOCK_SIZE, 0, message_size);

   uchar inner_hash[];
   if(!QSha256(inner_input, inner_hash))
      return false;

   uchar outer_input[];
   ArrayResize(outer_input, Q_HMAC_BLOCK_SIZE + 32);
   ArrayCopy(outer_input, outer_pad, 0, 0, Q_HMAC_BLOCK_SIZE);
   ArrayCopy(outer_input, inner_hash, Q_HMAC_BLOCK_SIZE, 0, 32);

   return QSha256(outer_input, mac);
}

//--- mac hex for the gateway authentication context
bool QAuthMac(const string secret, const string nonce_hex, string &mac_hex)
{
   uchar key[];
   uchar message[];
   uchar mac[];
   if(!QStringToBytes(secret, key))
      return false;
   if(!QStringToBytes("QUANT1|" + nonce_hex, message))
      return false;
   if(!QHmacSha256(key, message, mac))
      return false;
   mac_hex = QHexEncode(mac);
   return (StringLen(mac_hex) == 64);
}

#endif // QUANT_AUTH_MQH
