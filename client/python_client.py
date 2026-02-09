import socket
import struct
import random
import asyncio

MAGIC_NUMBER = 0xCAFEBEEF
REQUEST_HEADER_FORMAT = '>III'
RESPONSE_HEADER_FORMAT = '>IIII'
REQUEST_HEADER_SIZE = struct.calcsize(REQUEST_HEADER_FORMAT)
RESPONSE_HEADER_SIZE = struct.calcsize(RESPONSE_HEADER_FORMAT)

class FMPClient:
    def __init__(self, host, port):
        self.request_id = 0
        self.host = host
        self.port = port
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket.setblocking(False)

    async def connect(self):
        await asyncio.get_running_loop().sock_connect(self.socket, (self.host, self.port))

    async def send(self, parts: list[str]):
        await self.send_message_parts(parts)
        result = await self.read_message()
        return result

    async def send_message_parts(self, parts: list[str]):
        message_length = REQUEST_HEADER_SIZE # For the header: [4 bytes Magic number] + [4 bytes message length] [4 bytes request id]
        parts_body = []

        for part in parts:
            if isinstance(part, str):
                part = part.encode('utf-8')

            message_length += 4 + len(part)
            parts_body.append(struct.pack('>I', len(part)))
            parts_body.append(part)

        message = [struct.pack('>I', MAGIC_NUMBER), struct.pack('>I', message_length), struct.pack('>I', self.request_id)]
        message.extend(parts_body)
        message_bytes = b''.join(message)
        self.request_id += 1

        await asyncio.get_running_loop().sock_sendall(self.socket, message_bytes)

    async def read_message(self):
        message_length, request_id, out_status = await self._read_header()
        message = await self._read_bytes(message_length - RESPONSE_HEADER_SIZE)

        return message

    def close(self):
        self.socket.close()

    async def _read_bytes(self, num_bytes: int):
        data = bytearray()

        while len(data) < num_bytes:
            packet = await asyncio.get_running_loop().sock_recv(self.socket, num_bytes - len(data))
            if not packet:
                return None
            data.extend(packet)

        return data

    async def _read_header(self):
        header = await self._read_bytes(RESPONSE_HEADER_SIZE)
        h_magic_number, h_message_length, h_request_id, h_out_status = struct.unpack(RESPONSE_HEADER_FORMAT, header)

        if h_magic_number != MAGIC_NUMBER:
            raise ValueError(f"Invalid magic number: {h_magic_number}, expected {MAGIC_NUMBER}")

        return h_message_length, h_request_id, h_out_status


async def run():
    client = FMPClient('localhost', 10011)
    await client.connect()

    resp = await client.send(['SET', 'test', 'my test value'])
    resp = await client.send(['GET', 'test'])
    resp = await client.send(['SET', 'test', 'Updated'])
    resp = await client.send(['GET', 'test'])

    rand_keys = [random.randint(0, 100) for _ in range(100)]

    set_commands = [['SET', f'key_{i}_{rand_keys[i]}', f'value_{random.random()}'] for i in range(100)]
    get_commands = [['GET', f'key_{i}_{rand_keys[i]}'] for i in range(100)]

    responses_set = [await client.send(cmd) for cmd in set_commands]
    responses_get = [await client.send(cmd) for cmd in get_commands]

    print([val.decode('utf-8') for val in responses_get])

    client.close()


if __name__ == '__main__':
    asyncio.run(run())
