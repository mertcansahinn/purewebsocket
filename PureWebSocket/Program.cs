
using System;
using System.Threading.Channels;
using System.Threading.Tasks;
using static PureWebSocket.WebSocketServer;

namespace PureWebSocket
{
    internal class Program
    {
        static async Task Main(string[] args)
        {
            var server = new WebSocketServer("0.0.0.0", 8080);

            server.OnTextMessage += async (id, msg) =>
            {
                Console.WriteLine($"Client {id}: {msg}");
                var res = new Envelope
                {
                    Payload = string.Format("[{0}]  {1}", DateTime.Now.ToString(), msg)

                };
                await server.BroadcastAsync(res);
            };
            await server.StartAsync();


            Console.ReadKey();
            await server.StopAsync();
            Console.ReadKey();
        }
    }
}
