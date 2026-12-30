"""Modbus units served by the proxy (the ``slave`` role): the inverse of :mod:`client`.

A :class:`ModbusListener` is one transport endpoint: a pymodbus server on a TCP, UDP or TLS socket or on a serial
port, serving one or more :class:`ServedUnit` objects, each a unit id with its own register tables. The served values
are the register tables of a pymodbus ``SimDevice`` per unit: one block per Modbus table (coils, discrete inputs,
holding registers, input registers) covering the configured addresses. The register data types come from the same
:class:`RegisterSpec` rows the client role uses, plus a topic, whether the master may write the point
(``remote_writable``) and an ``initial_value``.

Platform writes (``WRITE_POINTS``) encode the value into the registers through the datastore API; the master's writes
reach the ``SimDevice.action`` hook, which refuses them for pads, unregistered registers and points that are not
remote-writable (ILLEGAL_ADDRESS, as Modbus has no better code) and otherwise lets them through, then decodes the
affected points and pushes them to the caller. Reads from the master are answered by pymodbus from the registers. A
request for a unit the listener does not serve is answered ILLEGAL_ADDRESS by a sentinel unit of invalid registers.
"""
from __future__ import annotations

import asyncio
import logging
import ssl
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from pymodbus.constants import ExcCodes
from pymodbus.server import ModbusSerialServer, ModbusTcpServer, ModbusTlsServer, ModbusUdpServer
from pymodbus.simulator import DataType, SimData, SimDevice

from .registers import BIT_TABLES, RegisterMap, RegisterSpec, parse_type_spec

_log = logging.getLogger(__name__)

PushCallback = Callable[[dict[str, Any]], Awaitable[None]]
TABLES = ('coil', 'discrete_input', 'holding', 'input')
TRANSPORTS = ('tcp', 'udp', 'tls', 'serial')
#: Function code the proxy uses to read, and to set, each table through the datastore.
READ_CODE = {'coil': 1, 'discrete_input': 2, 'holding': 3, 'input': 4}
#: Which table a master's write function code touches.
WRITE_TABLE = {5: 'coil', 15: 'coil', 6: 'holding', 16: 'holding', 22: 'holding', 23: 'holding'}
DEFAULT_PORTS = {'tcp': 502, 'udp': 502, 'tls': 802}


@dataclass(frozen=True)
class ServedPoint:
    topic: str
    table: str
    spec: RegisterSpec
    remote_writable: bool
    initial_value: Any = None

    @classmethod
    def from_dict(cls, table: str, row: dict) -> 'ServedPoint':
        if table not in TABLES:
            raise ValueError(f'unknown Modbus table {table!r}')
        fields = {k: row[k] for k in ('address', 'data_type', 'count', 'word_order', 'string_encoding', 'byte_swap') if k in row}
        if isinstance(fields.get('data_type'), str):
            data_type, parsed_count, little = parse_type_spec(fields['data_type'])
            fields['data_type'] = data_type
            fields.setdefault('count', parsed_count)
            if little:
                fields['byte_swap'] = True
                fields.setdefault('word_order', 'little')
        if fields.get('count') is None:
            fields.pop('count', None)
        spec = RegisterSpec(**fields)
        remote_writable = row.get('remote_writable')
        if remote_writable in (None, ''):
            remote_writable = table in ('coil', 'holding') and not spec.is_pad
        return cls(topic=str(row.get('topic') or f'{table}:{spec.address}'), table=table, spec=spec,
                   remote_writable=bool(remote_writable) and not spec.is_pad, initial_value=row.get('initial_value'))


class ServedUnit:
    """One unit id on a listener: its point table and the values it serves."""

    def __init__(self, unit_id: int, push: PushCallback | None = None, remote_id=None):
        self.unit_id = int(unit_id)
        self.push, self.remote_id = push, remote_id
        self.listener: ModbusListener | None = None
        self.points: dict[str, ServedPoint] = {}
        self.maps: dict[str, RegisterMap] = {}
        self.by_address: dict[tuple[str, int], ServedPoint] = {}
        self.values: dict[str, Any] = {}             # the last value stored or accepted, by topic
        self.seeded = 0
        self._own_write = False
        self._pushes: set[asyncio.Task] = set()      # pushes in flight, held so none is collected mid-send

    # ---- configuration ------------------------------------------------------------------------------------------
    def configure_points(self, tables: dict[str, list[dict]]) -> dict:
        """Replace the point table; a bad row rejects the whole table. Returns a per-table summary."""
        points: dict[str, ServedPoint] = {}
        maps: dict[str, RegisterMap] = {}
        by_address: dict[tuple[str, int], ServedPoint] = {}
        for table, rows in tables.items():
            reg_map = RegisterMap(table)
            for index, row in enumerate(rows):
                try:
                    point = ServedPoint.from_dict(table, row)
                    reg_map.add(point.spec)
                except (ValueError, TypeError, KeyError) as e:
                    raise ValueError(f'Invalid spec {index} for {table} table: {e}') from e
                if not point.spec.is_pad:
                    if point.topic in points:
                        raise ValueError(f'{point.topic} is registered twice')
                    points[point.topic] = point
                    by_address[(table, point.spec.address)] = point
            maps[table] = reg_map
        self.points, self.maps, self.by_address = points, maps, by_address
        return {table: {'points': sum(1 for p in points.values() if p.table == table), 'specs': len(reg_map)}
                for table, reg_map in maps.items()}

    def describe(self) -> dict:
        return {'unit_id': self.unit_id, 'points': len(self.points),
                'tables': {t: {'addresses': [m.address for m in reg_map]} for t, reg_map in self.maps.items()}}

    def sim_device(self) -> SimDevice:
        blocks = []
        for table in TABLES:
            reg_map = self.maps.get(table)
            specs = list(reg_map) if reg_map else []
            if not specs:
                blocks.append([SimData(address=0, count=1, values=False if table in BIT_TABLES else 0,
                                       datatype=DataType.BITS if table in BIT_TABLES else DataType.REGISTERS)])
                continue
            start, end = min(s.address for s in specs), max(s.end for s in specs)
            count = end - start + 1
            if table in BIT_TABLES:
                count = -(-count // 16) * 16                   # bit blocks come in whole registers
                blocks.append([SimData(address=start, count=count, values=False, datatype=DataType.BITS)])
            else:
                blocks.append([SimData(address=start, count=count, values=0, datatype=DataType.REGISTERS)])
        return SimDevice(id=self.unit_id, simdata=(blocks[0], blocks[1], blocks[2], blocks[3]), action=self._action)

    # ---- values -------------------------------------------------------------------------------------------------
    @property
    def _context(self):
        if self.listener is None or self.listener.server is None:
            raise ValueError('not serving')
        return self.listener.server.context

    async def _store(self, point: ServedPoint, value: Any):
        context = self._context
        self._own_write = True
        try:
            encoded = point.spec.encode(value, point.table in BIT_TABLES)
            result = await context.async_setValues(self.unit_id, READ_CODE[point.table], point.spec.address, encoded)
        finally:
            self._own_write = False
        if result is not None:
            raise ValueError(f'datastore refused the write: {result.name}')
        self.values[point.topic] = point.spec.decode(encoded, point.table in BIT_TABLES)

    async def _current(self, point: ServedPoint):
        raw = await self._context.async_getValues(self.unit_id, READ_CODE[point.table], point.spec.address, point.spec.count)
        if isinstance(raw, ExcCodes):
            raise ValueError(f'datastore refused the read: {raw.name}')
        return point.spec.decode(raw, point.table in BIT_TABLES)

    async def load(self, values: dict[str, Any] | None, kept: dict[str, Any]):
        """Fill a freshly built datastore: held values first, then the caller's, then the rows' starting values."""
        values = values or {}
        self.values = {}
        self.seeded = 0
        for topic, point in self.points.items():
            if topic in kept:
                value, source = kept[topic], 'held'
            elif values.get(topic) is not None:
                value, source = values[topic], 'seed'
            else:
                value, source = point.initial_value, 'starting'
            if value in (None, ''):
                continue
            try:
                await self._store(point, value)
                self.seeded += source == 'seed'
            except (ValueError, TypeError) as e:
                _log.warning(f'unit {self.unit_id}: {source} value {value!r} for {topic} ignored: {e}')

    async def read(self, topics: list[str] | None, **_) -> tuple[dict, dict]:
        topics = list(topics) if topics is not None else list(self.points)
        results, errors = {}, {}
        for topic in topics:
            point = self.points.get(topic)
            if point is None:
                errors[topic] = 'unregistered topic'
                continue
            try:
                results[topic] = await self._current(point)
            except ValueError as e:
                errors[topic] = str(e)
        return results, errors

    async def write(self, values: dict[str, Any], **_) -> tuple[dict, dict]:
        """Store the platform's values in the served registers."""
        results, errors = {}, {}
        for topic, value in values.items():
            point = self.points.get(topic)
            if point is None:
                errors[topic] = 'unregistered topic'
                continue
            try:
                await self._store(point, value)
            except (ValueError, TypeError) as e:
                errors[topic] = f'bad value {value!r}: {e}'
                continue
            results[topic] = {'status': 'stored', 'value': value}
        return results, errors

    async def push_all(self) -> dict[str, Any]:
        values = {}
        for topic, point in self.points.items():
            if topic in self.values:
                try:
                    values[topic] = await self._current(point)
                except ValueError:
                    continue
        if values and self.push is not None:
            await self.push(values)
        return values

    # ---- the master's writes ------------------------------------------------------------------------------------
    async def _action(self, func_code: int, start_address: int, address: int, count: int, registers, values):
        """pymodbus calls this on every access, before applying it. Writes from the master are checked here."""
        if values is None or self._own_write:
            return None
        table = WRITE_TABLE.get(func_code)
        if table is None:
            return ExcCodes.ILLEGAL_FUNCTION
        reg_map = self.maps.get(table)
        affected = list(reg_map.in_range(address, address + len(values) - 1)) if reg_map else []
        covered = set()
        for spec in affected:
            point = self.by_address.get((table, spec.address))
            if spec.is_pad or point is None or not point.remote_writable:
                _log.info(f'unit {self.unit_id}: refusing a write to {table} {address}+{len(values)}: '
                          f'{"pad" if spec.is_pad else "not remotely writable"} at {spec.address}.')
                return ExcCodes.ILLEGAL_ADDRESS
            covered.update(range(spec.address, spec.end + 1))
        if not affected or any(a not in covered for a in range(address, address + len(values))):
            _log.info(f'unit {self.unit_id}: refusing a write to unregistered {table} address {address}+{len(values)}.')
            return ExcCodes.ILLEGAL_ADDRESS
        # After pymodbus has applied the write: this runs before it, so the read-back must wait a loop turn.
        asyncio.get_running_loop().call_soon(self._start_after_write, table, affected)
        return None

    def _start_after_write(self, table: str, specs: list[RegisterSpec]) -> None:
        task = asyncio.get_running_loop().create_task(self._after_write(table, specs))
        self._pushes.add(task)
        task.add_done_callback(self._pushes.discard)

    async def _after_write(self, table: str, specs: list[RegisterSpec]):
        values = {}
        for spec in specs:
            point = self.by_address.get((table, spec.address))
            if point is None:
                continue
            try:
                value = await self._current(point)
            except ValueError as e:
                _log.warning(f'unit {self.unit_id}: unable to read back {point.topic} after a write: {e}')
                continue
            self.values[point.topic] = value
            values[point.topic] = value
        if values and self.push is not None:
            try:
                await self.push(values)
            except Exception as e:    # pragma: no cover
                _log.warning(f'unit {self.unit_id}: unable to push the master\'s write: {e}')


class ModbusListener:
    """A pymodbus server on one transport endpoint, serving one or more units."""

    def __init__(self, transport: str, address: str, port: int | None = None, *, cert_path: str | None = None,
                 key_path: str | None = None, ca_path: str | None = None, client_auth: bool = False,
                 baudrate: int = 9600, bytesize: int = 8, parity: str = 'N', stopbits: float = 1):
        transport = str(transport).lower().strip()
        if transport not in TRANSPORTS:
            raise ValueError(f'unsupported transport {transport!r}; one of {TRANSPORTS}')
        self.transport, self.address = transport, str(address)
        self.port = int(port) if port is not None else DEFAULT_PORTS.get(transport, 0)
        self.cert_path, self.key_path, self.ca_path, self.client_auth = cert_path, key_path, ca_path, bool(client_auth)
        self.baudrate, self.bytesize, self.parity, self.stopbits = int(baudrate), int(bytesize), str(parity)[:1].upper() or 'N', stopbits
        self.units: dict[int, ServedUnit] = {}
        self.server = None

    @classmethod
    def key(cls, transport: str, address: str, port: int | None) -> str:
        transport = str(transport).lower().strip()
        if transport == 'serial':
            return f'served:serial:{address}'
        return f"served:{transport}:{address}:{port if port is not None else DEFAULT_PORTS.get(transport, 0)}"

    @property
    def bound_port(self) -> int | None:
        if self.transport == 'serial':
            return None
        transport = getattr(self.server, 'transport', None)
        sockets = getattr(transport, 'sockets', None)
        if sockets:
            return sockets[0].getsockname()[1]
        if transport is not None and hasattr(transport, 'get_extra_info'):
            sockname = transport.get_extra_info('sockname')
            if sockname:
                return sockname[1]
        return self.port

    def describe(self) -> dict:
        return {'role': 'slave', 'transport': self.transport, 'address': self.address, 'port': self.bound_port,
                'units': {unit_id: unit.describe() for unit_id, unit in self.units.items()}, 'listening': self.server is not None}

    def add_unit(self, unit: ServedUnit):
        unit.listener = self
        self.units[unit.unit_id] = unit

    def remove_unit(self, unit_id: int) -> ServedUnit | None:
        unit = self.units.pop(unit_id, None)
        if unit is not None:
            unit.listener = None
        return unit

    def _ssl_context(self) -> ssl.SSLContext:
        if not self.cert_path:
            raise ValueError('A served Modbus TLS unit needs cert_path and key_path (its server certificate).')
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(self.cert_path, self.key_path or None)
        if self.client_auth:
            ctx.verify_mode = ssl.CERT_REQUIRED
            if self.ca_path:
                ctx.load_verify_locations(self.ca_path)
        return ctx

    def _sentinel(self) -> SimDevice:
        """Unit 0 of invalid registers: requests for units this listener does not serve answer ILLEGAL_ADDRESS."""
        return SimDevice(id=0, simdata=([SimData(0, 1, False, DataType.BITS)], [SimData(0, 1, False, DataType.BITS)],
                                        [SimData(0, 1, datatype=DataType.INVALID)], [SimData(0, 1, datatype=DataType.INVALID)]))

    async def start(self, values: dict[int, dict[str, Any]] | None = None):
        """(Re)build the datastore from every unit's point table and serve it. Values of points that stay are kept;
        ``values`` is ``{unit_id: {topic: value}}`` from the callers, applied ahead of the rows' starting values."""
        values = values or {}
        kept = {unit_id: {t: v for t, v in unit.values.items() if t in unit.points} for unit_id, unit in self.units.items()}
        await self.stop()
        devices = [unit.sim_device() for unit in self.units.values()]
        if 0 not in self.units:
            devices.append(self._sentinel())
        if self.transport == 'tcp':
            self.server = ModbusTcpServer(devices, address=(self.address, self.port))
        elif self.transport == 'udp':
            self.server = ModbusUdpServer(devices, address=(self.address, self.port))
        elif self.transport == 'tls':
            self.server = ModbusTlsServer(devices, address=(self.address, self.port), sslctx=self._ssl_context())
        else:
            # pymodbus 3.16: a list of devices is the multi-unit form; allow_multiple_devices is gone.
            self.server = ModbusSerialServer(devices, port=self.address, baudrate=self.baudrate, bytesize=self.bytesize,
                                             parity=self.parity, stopbits=int(self.stopbits))
        try:
            await self.server.serve_forever(background=True)
        except Exception:
            self.server = None
            raise
        if self.port == 0 and self.transport != 'serial':
            self.port = self.bound_port or 0            # a listener bound to an ephemeral port keeps it across rebuilds
        for unit_id, unit in self.units.items():
            await unit.load(values.get(unit_id), kept.get(unit_id, {}))
        where = self.address if self.transport == 'serial' else f'{self.address}:{self.bound_port}'
        _log.info(f'Serving Modbus {self.transport} units {sorted(self.units)} on {where}.')

    async def stop(self):
        if self.server is not None:
            try:
                await self.server.shutdown()
            except Exception as e:    # pragma: no cover
                _log.debug(f'Error stopping the {self.transport} listener on {self.address}: {e}')
            self.server = None
