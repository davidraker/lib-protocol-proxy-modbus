"""Test parties for the Modbus proxy: a SunSpec device for a master under test to poll and write, and a master for a
server under test. Install with the ``testing`` extra (``protocol-proxy-modbus[testing]``, which adds pysunspec2 for the
SunSpec layout); nothing here is imported by the proxy.

The parties carry Modbus over pymodbus, as the proxy does, but they never use the proxy's register code or pymodbus's
value conversion: values are typed by the registry's ``data_type`` column and turned into big-endian 16-bit words here,
with ``struct``, as SunSpec specifies. A mistake in how the proxy encodes or decodes a value (word order, signedness,
string padding, register counts) therefore shows up as a wrong value instead of being mirrored on both sides.

``SunSpecDevice`` is a Modbus TCP slave holding a registry's points, optionally laid out as a scannable SunSpec device;
``ModbusMaster`` reads and writes a unit a server under test serves."""
import asyncio
import csv
import re
import struct
import threading
from pathlib import Path

from pymodbus.client import ModbusTcpClient
from pymodbus.constants import ExcCodes
from pymodbus.exceptions import ModbusException
from pymodbus.server import ModbusTcpServer
from pymodbus.simulator import DataType, SimData, SimDevice

FORMATS = {'INT16': '>h', 'UINT16': '>H', 'INT32': '>i', 'UINT32': '>I', 'INT64': '>q', 'UINT64': '>Q', 'FLOAT32': '>f'}


class PointTable:
    """The registry's points: name -> (address, data type, register count)."""
    def __init__(self, registry_csv: Path):
        self.points: dict[str, tuple[int, str, int]] = {}
        self.defaults: dict[str, object] = {}
        with Path(registry_csv).open(newline='') as f:
            for row in csv.DictReader(f):
                name, dtype = row['volttron_point_name'], row['data_type'].strip()
                address = int(row['address'])
                self.points[name] = (address, dtype, self.count_of(dtype))
                default = row.get('default_value', '')
                if default not in ('', None):
                    self.defaults[name] = self.parse(dtype, default)

    @staticmethod
    def count_of(dtype: str) -> int:
        if m := re.fullmatch(r'string\[(\d+)\]', dtype, re.IGNORECASE):
            return (int(m.group(1)) + 1) // 2                     # string[N]: N characters, two per register
        return struct.calcsize(FORMATS[dtype.upper()]) // 2

    @staticmethod
    def parse(dtype: str, text: str):
        if dtype.lower().startswith('string'):
            return text
        return float(text) if dtype.upper() == 'FLOAT32' else int(float(text))

    @staticmethod
    def to_words(dtype: str, value) -> list[int]:
        if dtype.lower().startswith('string'):
            count = PointTable.count_of(dtype)
            data = str(value).encode('utf8')[:2 * count].ljust(2 * count, b'\x00')
        else:
            fmt = FORMATS[dtype.upper()]
            data = struct.pack(fmt, float(value) if fmt == '>f' else int(value))
        return list(struct.unpack(f'>{len(data) // 2}H', data))

    @staticmethod
    def from_words(dtype: str, words: list[int]):
        data = struct.pack(f'>{len(words)}H', *words)
        if dtype.lower().startswith('string'):
            return data.rstrip(b'\x00').decode('utf8', 'replace')
        return struct.unpack(FORMATS[dtype.upper()], data)[0]


SUNS_BASE = 40000                     # where a SunSpec device places the 'SunS' marker (also 0 and 50000 by the spec)


class SunSpecDevice:
    """A Modbus TCP slave (unit ``unit_id``) whose registers are the registry's points at their addresses, seeded from
    the registry's default values. The harness reads and sets its state directly: it *is* the device. Function codes
    3 and 4 read the same words and 6 and 16 write them; addresses the device does not hold answer ILLEGAL_ADDRESS
    and other function codes ILLEGAL_FUNCTION.

    With ``device_json`` (the pysunspec2 device description the registry was discovered from) the device also serves
    the SunSpec structure a scanner looks for: the ``SunS`` marker at 40000, each model's ID and length header and
    its whole register image, and the end marker, so pysunspec2 (and SunSpec discovery) can scan it as a real
    inverter. Registry defaults still seed the point values afterwards.

    The server runs on its own event loop in a thread, so synchronous tests and harnesses can use it; ``port`` is the
    bound port once ``start()`` returns (pass 0 for an ephemeral one)."""
    FUNCTION_CODES = (3, 4, 6, 16)

    def __init__(self, registry_csv: Path, host: str = '127.0.0.1', port: int = 0, unit_id: int = 1,
                 device_json: Path | None = None):
        self.table = PointTable(registry_csv)
        self.unit_id = unit_id
        self.host, self.port = host, port
        self.words: dict[int, int] = {}                    # the device's state: address -> 16-bit word
        self.written: list[tuple[str, object]] = []        # what masters wrote, in order: one entry per point per request
        self._lock = threading.Lock()
        if device_json is not None:
            self._serve_sunspec_structure(Path(device_json))
        for name, value in self.table.defaults.items():
            self.set_point(name, value)
        for name, (address, dtype, count) in self.table.points.items():
            for a in range(address, address + count):
                self.words.setdefault(a, 0)
        self.server: ModbusTcpServer | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None

    def _serve_sunspec_structure(self, device_json: Path):
        """Lay out the 'SunS' marker, every model's header and register image, and the end marker from a pysunspec2
        device description (the models' addresses and lengths come from pysunspec2 itself)."""
        import sunspec2.file.client as file_client
        device = file_client.FileClientDevice(str(device_json))
        device.scan()
        self.words[SUNS_BASE], self.words[SUNS_BASE + 1] = 0x5375, 0x6E53          # 'Su' 'nS'
        end = SUNS_BASE + 2
        for model_id, instances in device.models.items():
            if not isinstance(model_id, int):
                continue
            for model in instances:
                image = model.get_mb()                                             # ID, L and the points, big-endian
                for i, word in enumerate(struct.unpack(f'>{len(image) // 2}H', image)):
                    self.words[model.model_addr + i] = word
                end = max(end, model.model_addr + len(image) // 2)
        self.words[end], self.words[end + 1] = 0xFFFF, 0                            # end-of-models marker

    def _sim_device(self) -> SimDevice:
        """One shared block per run of consecutive addresses the device holds; pymodbus refuses the gaps between them.
        The block's own registers are not the state: ``_action`` fills them from ``words`` on every read."""
        runs: list[list[int]] = []
        for address in sorted(self.words):
            if runs and address == runs[-1][0] + runs[-1][1]:
                runs[-1][1] += 1
            else:
                runs.append([address, 1])
        blocks = [SimData(address=a, count=n, values=0, datatype=DataType.REGISTERS) for a, n in runs]
        return SimDevice(id=self.unit_id, simdata=blocks, action=self._action)

    async def _action(self, function_code: int, start_address: int, address: int, count: int, registers: list[int],
                      values: list[int] | None) -> ExcCodes | None:
        """pymodbus calls this on every access, after checking the addresses and before answering or applying it."""
        if function_code not in self.FUNCTION_CODES:
            return ExcCodes.ILLEGAL_FUNCTION
        offset = address - start_address
        with self._lock:
            if values is None:
                registers[offset:offset + count] = [self.words[a] for a in range(address, address + count)]
                return None
            for i, value in enumerate(values):
                self.words[address + i] = int(value) & 0xFFFF
        self._note_write(address, len(values))
        return None

    def start(self):
        ready, failure = threading.Event(), []

        async def serve():
            self.server = ModbusTcpServer(self._sim_device(), address=(self.host, self.port))
            await self.server.serve_forever(background=True)
            self.port = self.server.transport.sockets[0].getsockname()[1]

        def run():
            loop = self._loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            try:
                loop.run_until_complete(serve())
            except BaseException as e:                     # a bind failure: raised by start() in the caller's thread
                failure.append(e)
                ready.set()
                loop.close()
                return
            ready.set()
            try:
                loop.run_forever()
            finally:
                loop.close()

        self._thread = threading.Thread(target=run, name='sunspec-device', daemon=True)
        self._thread.start()
        if not ready.wait(10):
            raise TimeoutError(f'SunSpec device did not start on {self.host}:{self.port}')
        if failure:
            raise failure[0]
        return self

    def stop(self):
        if self._loop is None or self._loop.is_closed():
            return
        if self.server is not None:
            asyncio.run_coroutine_threadsafe(self.server.shutdown(), self._loop).result(10)
            self.server = None
        self._loop.call_soon_threadsafe(self._loop.stop)
        self._thread.join(10)

    def _note_write(self, address: int, count: int):
        end = address + count
        for name, (start, dtype, length) in self.table.points.items():
            if start < end and address < start + length:
                self.written.append((name, self.get_point(name)))

    def set_point(self, name: str, value):
        address, dtype, count = self.table.points[name]
        with self._lock:
            for i, word in enumerate(PointTable.to_words(dtype, value)):
                self.words[address + i] = word

    def get_point(self, name: str):
        address, dtype, count = self.table.points[name]
        with self._lock:
            return PointTable.from_words(dtype, [self.words[address + i] for i in range(count)])

    def writes_of(self, name: str) -> list:
        return [v for n, v in self.written if n == name]


class ModbusMaster:
    """An external Modbus TCP master reading and writing the unit the platform serves. Each call opens its own
    connection, as a separate master on the network would; an exception response or no response raises
    ``ModbusException``."""
    def __init__(self, registry_csv: Path, host: str, port: int, unit_id: int = 1, timeout: float = 5.0):
        self.table = PointTable(registry_csv)
        self.host, self.port, self.unit_id, self.timeout = host, port, unit_id, timeout

    def _call(self, request):
        client = ModbusTcpClient(self.host, port=self.port, timeout=self.timeout, retries=0)
        if not client.connect():
            raise ModbusException(f'cannot connect to {self.host}:{self.port}')
        try:
            response = request(client)
        finally:
            client.close()
        if response.isError():
            raise ModbusException(f'unit {self.unit_id} at {self.host}:{self.port} answered {response}')
        return response

    def read_point(self, name: str):
        address, dtype, count = self.table.points[name]
        response = self._call(lambda c: c.read_holding_registers(address, count=count, device_id=self.unit_id))
        return PointTable.from_words(dtype, list(response.registers))

    def write_point(self, name: str, value):
        address, dtype, count = self.table.points[name]
        words = PointTable.to_words(dtype, value)
        if len(words) == 1:
            self._call(lambda c: c.write_register(address, words[0], device_id=self.unit_id))
        else:
            self._call(lambda c: c.write_registers(address, words, device_id=self.unit_id))
