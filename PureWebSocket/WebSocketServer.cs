using System;
using System.Collections.Concurrent;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;

namespace PureWebSocket
{
    public sealed class WebSocketServer : IDisposable
    {
        // ========== Public DTOs ==========
        public sealed class Header
        {
            public string RequestId { get; set; }
            public Guid ClientId { get; set; }
        }

        public sealed class Envelope
        {
            public Header Header { get; set; }
            public object Payload { get; set; }
        }

        // ========== Client State ==========
        private sealed class ClientState
        {
            public Guid Id;
            public TcpClient Tcp;
            public NetworkStream Stream;
            public Channel<Envelope> Outgoing;
            public Task SendLoopTask;
        }

        // ========== Fields ==========
        private readonly IPAddress _ip;
        private readonly int _port;

        private TcpListener _listener;
        private CancellationTokenSource _cts;

        private readonly ConcurrentDictionary<Guid, ClientState> _clients =
            new ConcurrentDictionary<Guid, ClientState>();

        // Text mesaj almak istersen kalsın diye bıraktım (client text gönderirse)
        public event Func<Guid, string, Task> OnTextMessage;

        public WebSocketServer(string ip, int port)
        {
            if (ip == null) throw new ArgumentNullException(nameof(ip));
            _ip = IPAddress.Parse(ip);
            _port = port;
        }

        public Task StartAsync()
        {
            if (_listener != null) return Task.CompletedTask;

            _cts = new CancellationTokenSource();
            _listener = new TcpListener(_ip, _port);
            _listener.Start();

            _ = AcceptLoopAsync(_cts.Token);
            return Task.CompletedTask;
        }

        public async Task StopAsync()
        {
            if (_listener == null) return;

            try
            {
                _cts.Cancel();

                try { _listener.Stop(); } catch { }

                foreach (var kv in _clients)
                {
                    try
                    {
                        kv.Value.Outgoing.Writer.TryComplete();
                    }
                    catch { }
                }

                foreach (var kv in _clients)
                {
                    try { kv.Value.Tcp.Close(); } catch { }
                }

                _clients.Clear();
            }
            finally
            {
                _listener = null;
                _cts.Dispose();
                _cts = null;
            }

            await Task.CompletedTask;
        }

        // =================== Public Send APIs (write to channel only) ===================

        public async ValueTask<bool> SendAsync(Guid clientId, Envelope message)
        {
            if (!_clients.TryGetValue(clientId, out var client))
                return false;

            try
            {
                await client.Outgoing.Writer.WriteAsync(message);
                return true;
            }
            catch (ChannelClosedException)
            {
                return false;
            }
        }

        public async Task BroadcastAsync(Envelope message)
        {
            if (message == null) return;

            // Broadcast'ta ClientId tek bir kişiye ait değil, istersen Guid.Empty set edebilirsin.
            if (message.Header == null) message.Header = new Header();
            message.Header.ClientId = Guid.Empty;

            var tasks = _clients.Values.Select(c =>
            {
                // Her client'a ayrı instance yazmak daha güvenli (Payload mutable olabilir).
                var copy = new Envelope
                {
                    Header = new Header
                    {
                        RequestId = message.Header.RequestId,
                        ClientId = c.Id
                    },
                    Payload = message.Payload
                };

                return c.Outgoing.Writer.WriteAsync(copy).AsTask();
            });

            await Task.WhenAll(tasks);
        }

        // =================== Accept / Handle ===================

        private async Task AcceptLoopAsync(CancellationToken token)
        {
            while (!token.IsCancellationRequested)
            {
                TcpClient tcp = null;

                try
                {
                    tcp = await _listener.AcceptTcpClientAsync().ConfigureAwait(false);

                    var id = Guid.NewGuid();
                    var stream = tcp.GetStream();

                    // Handshake
                    if (!await PerformHandshakeAsync(stream).ConfigureAwait(false))
                    {
                        try { tcp.Close(); } catch { }
                        continue;
                    }

                    // Client state
                    var outgoing = CreateOutgoingChannel(capacity: 256); // istersen ayarla
                    var state = new ClientState
                    {
                        Id = id,
                        Tcp = tcp,
                        Stream = stream,
                        Outgoing = outgoing
                    };

                    if (!_clients.TryAdd(id, state))
                    {
                        try { tcp.Close(); } catch { }
                        continue;
                    }

                    // Send loop (single writer)
                    state.SendLoopTask = Task.Run(() => SendLoopAsync(state, token));

                    // Receive loop
                    _ = Task.Run(() => ReceiveLoopAsync(state, token));
                }
                catch (ObjectDisposedException)
                {
                    return;
                }
                catch
                {
                    try { tcp?.Close(); } catch { }
                }
            }
        }

        // =================== SendLoop ===================

        private async Task SendLoopAsync(ClientState client, CancellationToken token)
        {
            try
            {
                var reader = client.Outgoing.Reader;

                while (await reader.WaitToReadAsync(token).ConfigureAwait(false))
                {
                    while (reader.TryRead(out var msg))
                    {
                        // JSON serialize
                        string json = JsonSerializer.Serialize(msg);

                        // WebSocket text frame (server->client: mask yok)
                        await SendTextFrameAsync(client.Stream, json, token).ConfigureAwait(false);
                    }
                }
            }
            catch
            {
                // send loop hata -> client düşsün
            }
            finally
            {
                RemoveClient(client.Id);
            }
        }

        private static Channel<Envelope> CreateOutgoingChannel(int capacity)
        {
            // Bounded olsun ki slow client yüzünden memory uçmasın.
            // DropOldest: en eski mesajları atar, canlı data için ideal.
            // Alternatif: Wait (backpressure), DropWrite (yeni mesajları at)
            var options = new BoundedChannelOptions(capacity)
            {
                SingleReader = true,   // send loop tek okuyacak
                SingleWriter = false,  // broadcast/send farklı thread'lerden yazabilir
                FullMode = BoundedChannelFullMode.DropOldest
            };

            return Channel.CreateBounded<Envelope>(options);
        }

        // =================== ReceiveLoop ===================

        private async Task ReceiveLoopAsync(ClientState client, CancellationToken token)
        {
            try
            {
                while (!token.IsCancellationRequested && client.Tcp.Connected)
                {
                    var frame = await ReceiveFrameAsync(client.Stream, token).ConfigureAwait(false);
                    if (frame == null) break;

                    if (frame.Opcode == 8) // close
                    {
                        await SendCloseAsync(client.Stream, token).ConfigureAwait(false);
                        break;
                    }

                    if (frame.Opcode == 9) // ping
                    {
                        await SendControlFrameAsync(client.Stream, 10, frame.Payload, token).ConfigureAwait(false);
                        continue;
                    }

                    if (frame.Opcode == 1) // text
                    {
                        var text = Encoding.UTF8.GetString(frame.Payload ?? Array.Empty<byte>());
                        var handler = OnTextMessage;
                        if (handler != null)
                            await handler(client.Id, text).ConfigureAwait(false);
                    }
                }
            }
            catch
            {
            }
            finally
            {
                RemoveClient(client.Id);
            }
        }

        private void RemoveClient(Guid id)
        {
            if (_clients.TryRemove(id, out var c))
            {
                try { c.Outgoing.Writer.TryComplete(); } catch { }
                try { c.Tcp.Close(); } catch { }
            }
        }

        // =================== Handshake ===================

        private async Task<bool> PerformHandshakeAsync(NetworkStream stream)
        {
            var request = await ReadHttpHeaderAsync(stream, maxBytes: 16 * 1024).ConfigureAwait(false);
            if (request == null) return false;

            if (!Regex.IsMatch(request, "^GET", RegexOptions.IgnoreCase))
                return false;

            var keyMatch = Regex.Match(request, @"Sec-WebSocket-Key:\s*(.*)\r\n", RegexOptions.IgnoreCase);
            if (!keyMatch.Success)
                return false;

            string secKey = keyMatch.Groups[1].Value.Trim();

            string acceptKey = Convert.ToBase64String(
                SHA1.Create().ComputeHash(
                    Encoding.ASCII.GetBytes(secKey + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11")));

            string response =
                "HTTP/1.1 101 Switching Protocols\r\n" +
                "Connection: Upgrade\r\n" +
                "Upgrade: websocket\r\n" +
                "Sec-WebSocket-Accept: " + acceptKey + "\r\n\r\n";

            var responseBytes = Encoding.ASCII.GetBytes(response);
            await stream.WriteAsync(responseBytes, 0, responseBytes.Length).ConfigureAwait(false);

            return true;
        }

        private static async Task<string> ReadHttpHeaderAsync(NetworkStream stream, int maxBytes)
        {
            byte[] buffer = new byte[1024];
            var sb = new StringBuilder();
            int total = 0;

            while (true)
            {
                int read = await stream.ReadAsync(buffer, 0, buffer.Length).ConfigureAwait(false);

                if (read <= 0) return null;

                total += read;
                if (total > maxBytes) return null;

                sb.Append(Encoding.UTF8.GetString(buffer, 0, read));
                if (sb.ToString().Contains("\r\n\r\n"))
                    return sb.ToString();
            }
        }

        // =================== Framing ===================

        private sealed class WsFrame
        {
            public int Opcode;
            public byte[] Payload;
        }

        private async Task<WsFrame> ReceiveFrameAsync(NetworkStream stream, CancellationToken token)
        {
            byte[] header = new byte[2];
            await ReadExactAsync(stream, header, 2, token).ConfigureAwait(false);

            bool fin = (header[0] & 0b1000_0000) != 0;
            int opcode = header[0] & 0b0000_1111;

            bool masked = (header[1] & 0b1000_0000) != 0;
            ulong len7 = (ulong)(header[1] & 0b0111_1111);

            ulong payloadLen = len7;

            if (len7 == 126)
            {
                byte[] ext = new byte[2];
                await ReadExactAsync(stream, ext, 2, token).ConfigureAwait(false);
                payloadLen = ((ulong)ext[0] << 8) | ext[1];
            }
            else if (len7 == 127)
            {
                byte[] ext = new byte[8];
                await ReadExactAsync(stream, ext, 8, token).ConfigureAwait(false);

                payloadLen =
                    ((ulong)ext[0] << 56) |
                    ((ulong)ext[1] << 48) |
                    ((ulong)ext[2] << 40) |
                    ((ulong)ext[3] << 32) |
                    ((ulong)ext[4] << 24) |
                    ((ulong)ext[5] << 16) |
                    ((ulong)ext[6] << 8) |
                    ext[7];
            }

            if (opcode >= 8 && payloadLen > 125)
                throw new Exception("Invalid control frame length");

            byte[] maskKey = null;
            if (masked)
            {
                maskKey = new byte[4];
                await ReadExactAsync(stream, maskKey, 4, token).ConfigureAwait(false);
            }

            if (payloadLen > int.MaxValue)
                throw new Exception("Payload too large");

            byte[] payload = new byte[(int)payloadLen];
            if (payloadLen > 0)
                await ReadExactAsync(stream, payload, (int)payloadLen, token).ConfigureAwait(false);

            if (masked && payloadLen > 0)
            {
                for (ulong i = 0; i < payloadLen; i++)
                    payload[i] = (byte)(payload[i] ^ maskKey[i % 4]);
            }

            // Fragmentation minimal: desteklemiyorsan FIN=0 geldiğinde fail
            if (!fin && opcode != 0)
                throw new Exception("Fragmentation not supported");

            return new WsFrame { Opcode = opcode, Payload = payload };
        }

        private static async Task ReadExactAsync(NetworkStream stream, byte[] buffer, int count, CancellationToken token)
        {
            int offset = 0;
            while (offset < count)
            {
                token.ThrowIfCancellationRequested();
                int read = await stream.ReadAsync(buffer, offset, count - offset).ConfigureAwait(false);
                if (read == 0) throw new Exception("Connection closed");
                offset += read;
            }
        }

        private async Task SendTextFrameAsync(NetworkStream stream, string message, CancellationToken token)
        {
            byte[] payload = Encoding.UTF8.GetBytes(message ?? string.Empty);
            byte[] frame = BuildFrame(opcode: 1, payload: payload, mask: false);
            await stream.WriteAsync(frame, 0, frame.Length).ConfigureAwait(false);
        }

        private async Task SendCloseAsync(NetworkStream stream, CancellationToken token)
        {
            byte[] frame = BuildFrame(opcode: 8, payload: Array.Empty<byte>(), mask: false);
            await stream.WriteAsync(frame, 0, frame.Length).ConfigureAwait(false);
        }

        private async Task SendControlFrameAsync(NetworkStream stream, int opcode, byte[] payload, CancellationToken token)
        {
            if(payload == null) payload= Array.Empty<byte>();

            if (payload.Length > 125) throw new ArgumentException("Control payload must be <= 125 bytes");

            byte[] frame = BuildFrame(opcode: opcode, payload: payload, mask: false);
            await stream.WriteAsync(frame, 0, frame.Length).ConfigureAwait(false);
        }

        private static byte[] BuildFrame(int opcode, byte[] payload, bool mask)
        {
            if (payload == null) payload = Array.Empty<byte>();
            int payloadLen = payload.Length;

            byte[] header = new byte[14];
            int h = 0;

            header[h++] = (byte)(0b1000_0000 | (opcode & 0x0F)); // FIN=1
            byte maskBit = mask ? (byte)0b1000_0000 : (byte)0;

            if (payloadLen <= 125)
            {
                header[h++] = (byte)(maskBit | (byte)payloadLen);
            }
            else if (payloadLen <= ushort.MaxValue)
            {
                header[h++] = (byte)(maskBit | 126);
                header[h++] = (byte)((payloadLen >> 8) & 0xFF);
                header[h++] = (byte)(payloadLen & 0xFF);
            }
            else
            {
                header[h++] = (byte)(maskBit | 127);
                ulong len = (ulong)payloadLen;
                header[h++] = (byte)((len >> 56) & 0xFF);
                header[h++] = (byte)((len >> 48) & 0xFF);
                header[h++] = (byte)((len >> 40) & 0xFF);
                header[h++] = (byte)((len >> 32) & 0xFF);
                header[h++] = (byte)((len >> 24) & 0xFF);
                header[h++] = (byte)((len >> 16) & 0xFF);
                header[h++] = (byte)((len >> 8) & 0xFF);
                header[h++] = (byte)(len & 0xFF);
            }

            byte[] maskKey = null;
            if (mask)
            {
                maskKey = new byte[4];
                using (var rng = new RNGCryptoServiceProvider())
                    rng.GetBytes(maskKey);

                Buffer.BlockCopy(maskKey, 0, header, h, 4);
                h += 4;
            }

            byte[] frame = new byte[h + payloadLen];
            Buffer.BlockCopy(header, 0, frame, 0, h);

            if (!mask)
            {
                Buffer.BlockCopy(payload, 0, frame, h, payloadLen);
                return frame;
            }

            for (int i = 0; i < payloadLen; i++)
                frame[h + i] = (byte)(payload[i] ^ maskKey[i % 4]);

            return frame;
        }

        public void Dispose()
        {
            try { StopAsync().GetAwaiter().GetResult(); } catch { }
        }
    }
}