//+------------------------------------------------------------------+
//|  Transport.mqh · newline-delimited JSON over a TCP socket        |
//|                                                                  |
//|  The EA is a *client*: MQL5 has no listening socket, so the      |
//|  Rust bridge owns the listener and waits on 127.0.0.1.           |
//|                                                                  |
//|  Framing is one JSON object per line. Partial reads are buffered |
//|  and only complete lines are surfaced, so a split TCP segment    |
//|  can never be parsed as a message.                               |
//+------------------------------------------------------------------+
#ifndef QUANT_TRANSPORT_MQH
#define QUANT_TRANSPORT_MQH

#define Q_RX_CHUNK 8192
#define Q_MAX_BUFFER (4 * 1024 * 1024)

class CTransport
{
private:
   int            m_socket;
   string         m_host;
   uint           m_port;
   uint           m_connect_timeout_ms;
   uchar          m_rx[];
   int            m_rx_size;
   long           m_lines_sent;
   long           m_lines_received;
   string         m_last_error;

public:
                     CTransport();
                    ~CTransport();

   bool              Configure(const string host, const uint port, const uint connect_timeout_ms);
   bool              Connect();
   void              Disconnect();
   bool              IsConnected() const { return (m_socket >= 0); }

   bool              SendLine(const string line);
   //--- pump the socket into the internal buffer; false only on fatal socket error
   bool              Pump();
   //--- pop one complete line (empty when none is buffered)
   bool              NextLine(string &line);

   long              LinesSent()     const { return m_lines_sent; }
   long              LinesReceived() const { return m_lines_received; }
   string            LastError()     const { return m_last_error; }
};

CTransport::CTransport()
{
   m_socket = -1;
   m_host = "";
   m_port = 0;
   m_connect_timeout_ms = 3000;
   m_rx_size = 0;
   m_lines_sent = 0;
   m_lines_received = 0;
   m_last_error = "";
   ArrayResize(m_rx, Q_RX_CHUNK);
}

CTransport::~CTransport()
{
   Disconnect();
}

bool CTransport::Configure(const string host, const uint port, const uint connect_timeout_ms)
{
   m_host = host;
   m_port = port;
   m_connect_timeout_ms = (connect_timeout_ms > 0 ? connect_timeout_ms : 3000);
   return (StringLen(m_host) > 0 && m_port > 0);
}

bool CTransport::Connect()
{
   Disconnect();

   m_socket = SocketCreate();
   if(m_socket < 0)
   {
      m_last_error = "SocketCreate failed: " + IntegerToString(GetLastError());
      return false;
   }

   if(!SocketConnect(m_socket, m_host, m_port, m_connect_timeout_ms))
   {
      m_last_error = StringFormat("SocketConnect %s:%u failed: %d",
                                 m_host, m_port, GetLastError());
      SocketClose(m_socket);
      m_socket = -1;
      return false;
   }

   m_rx_size = 0;
   m_last_error = "";
   return true;
}

void CTransport::Disconnect()
{
   if(m_socket >= 0)
   {
      SocketClose(m_socket);
      m_socket = -1;
   }
   m_rx_size = 0;
}

bool CTransport::SendLine(const string line)
{
   if(m_socket < 0)
   {
      m_last_error = "not connected";
      return false;
   }

   uchar payload[];
   if(!QStringToBytes(line + "\n", payload))
   {
      m_last_error = "cannot encode message";
      return false;
   }

   const int total = ArraySize(payload);
   int offset = 0;
   while(offset < total)
   {
      uchar slice[];
      const int remaining = total - offset;
      ArrayResize(slice, remaining);
      if(remaining > 0)
         ArrayCopy(slice, payload, 0, offset, remaining);

      const int sent = SocketSend(m_socket, slice, remaining);
      if(sent <= 0)
      {
         m_last_error = StringFormat("SocketSend failed: %d", GetLastError());
         Disconnect();
         return false;
      }
      offset += sent;
   }

   m_lines_sent++;
   return true;
}

bool CTransport::Pump()
{
   if(m_socket < 0)
      return false;

   int guard = 0;
   while(SocketIsReadable(m_socket) > 0 && guard < 64)
   {
      guard++;
      uchar chunk[];
      ArrayResize(chunk, Q_RX_CHUNK);
      const int got = SocketRead(m_socket, chunk, Q_RX_CHUNK, 0);
      if(got <= 0)
      {
         //--- no data despite readability, or the peer closed the connection
         if(SocketIsReadable(m_socket) <= 0)
            break;
         m_last_error = "connection closed by peer";
         Disconnect();
         return false;
      }

      const int have = (m_rx_size > 0 ? m_rx_size : 0);
      if(have + (int)got > Q_MAX_BUFFER)
      {
         m_last_error = "receive buffer overflow";
         Disconnect();
         return false;
      }

      ArrayResize(m_rx, have + (int)got);
      ArrayCopy(m_rx, chunk, have, 0, (int)got);
      m_rx_size = have + (int)got;
   }
   return true;
}

bool CTransport::NextLine(string &line)
{
   line = "";
   if(m_rx_size <= 0)
      return false;

   int newline = -1;
   for(int i = 0; i < m_rx_size; i++)
   {
      if(m_rx[i] == (uchar)'\n')
      {
         newline = i;
         break;
      }
   }
   if(newline < 0)
      return false;

   string candidate = CharArrayToString(m_rx, 0, newline, CP_UTF8);

   const int remaining = m_rx_size - newline - 1;
   if(remaining > 0)
   {
      uchar rest[];
      ArrayResize(rest, remaining);
      ArrayCopy(rest, m_rx, 0, newline + 1, remaining);
      ArrayResize(m_rx, remaining);
      ArrayCopy(m_rx, rest, 0, 0, remaining);
   }
   else
   {
      ArrayResize(m_rx, 0);
   }
   m_rx_size = remaining;

   StringTrimLeft(candidate);
   StringTrimRight(candidate);
   if(StringLen(candidate) == 0)
      return NextLine(line);          //--- skip keep-alive blank lines

   line = candidate;
   m_lines_received++;
   return true;
}

#endif // QUANT_TRANSPORT_MQH
