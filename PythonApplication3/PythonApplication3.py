import asyncio
import sys
import concurrent.futures

HOST = '127.0.0.1'
PORT = 8888

class SimpleAsyncBroadcast:
    def __init__(self):
        self.clients = set()

    async def handle_client(self, reader, writer):
        """Обработка нового подключения"""
        addr = writer.get_extra_info('peername')
        print(f"\n[+] Подключен новый слушатель: {addr}")
        self.clients.add(writer)
        
        try:
            while True:
                data = await reader.read(100)
                if not data:
                    break
        except (ConnectionResetError, asyncio.CancelledError):
            pass
        finally:
            print(f"\n[-] Клиент {addr} отключился.")
            self.clients.discard(writer)
            writer.close()
            await writer.wait_closed()

    async def server_console_input(self):
        """Возможность сервера писать сообщения в консоль для рассылки"""
        loop = asyncio.get_event_loop()
        print("Сервер готов к рассылке. Введите текст и нажмите Enter:")
        
        with concurrent.futures.ThreadPoolExecutor() as pool:
            while True:
                message = await loop.run_in_executor(pool, sys.stdin.readline)
                if not message:
                    continue
                
                message = message.strip()
                if message:
                    await self.broadcast(f"[SERVER]: {message}")

    async def broadcast(self, message):
        """Отправка сообщения всем активным клиентам"""
        if not self.clients:
            print("[!] Нет активных клиентов для получения сообщения.")
            return

        print(f"[*] Рассылка: {message}")
        payload = (message + "\n").encode('utf-8')
        
        for writer in list(self.clients):
            try:
                writer.write(payload)
                await writer.drain()
            except Exception as e:
                print(f"[!] Ошибка отправки клиенту: {e}")
                self.clients.discard(writer)

    async def run_server(self):
        server = await asyncio.start_server(self.handle_client, HOST, PORT)
        print(f"[*] Сервер запущен на {HOST}:{PORT}")
        
        async with server:
            await asyncio.gather(
                server.serve_forever(),
                self.server_console_input()
            )

async def run_client():
    """Логика клиента (только чтение)"""
    try:
        reader, writer = await asyncio.open_connection(HOST, PORT)
        print(f"[*] Подключено к серверу {HOST}:{PORT}")
        print("[*] Ожидание входящих сообщений...\n")

        while True:
            line = await reader.readline()
            if not line:
                print("[!] Соединение разорвано сервером.")
                break
            print(f"{line.decode().strip()}")
            
    except ConnectionRefusedError:
        print("[!] Ошибка: Сервер не активен.")
    except Exception as e:
        print(f"[!] Произошла ошибка: {e}")

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Использование:\n  python script.py server\n  python script.py client")
        sys.exit(1)

    mode = sys.argv[1].lower()

    try:
        if mode == "server":
            asyncio.run(SimpleAsyncBroadcast().run_server())
        elif mode == "client":
            asyncio.run(run_client())
        else:
            print("Неверный аргумент. Используйте 'server' или 'client'.")
    except KeyboardInterrupt:
        print("\nЗавершение работы...")
