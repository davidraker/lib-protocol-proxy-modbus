import asyncio
import json
from uuid import UUID
import logging
import sys


from typing import Iterable

from functools import partial

from protocol_proxy.ipc import callback, ProtocolProxyMessage
from protocol_proxy.proxy.asyncio import AsyncioProtocolProxy

from .json import serialize
from .client import ModbusClient
from .server import ModbusListener, ServedUnit

_log = logging.getLogger(__name__)


ROLES = {'master': 'master', 'client': 'master', 'slave': 'slave', 'server': 'slave', 'outstation': 'slave'}


class ModbusProxy(AsyncioProtocolProxy):
    """One proxy process serves any number of Modbus devices over any mix of transports, and any number of Modbus TCP
    slaves served to remote masters, in either role as the registration says.

    Clients (one per gateway, keyed by transport, address and port) are created by REGISTER_REMOTE (or its older name
    REGISTER_DEVICE) with role ``master`` (the default); each holds the register data types of every unit behind it,
    declared via CONFIGURE_REGISTERS. Role ``slave`` (``server``) makes the proxy serve a unit instead: a pymodbus server
    on a TCP, UDP or TLS socket (``bind_host``, ``port``) or a serial port (``device_address``), one listener per
    endpoint serving every unit registered on it, whose registers hold the registered points. Reads and writes to a
    served unit are keyed by topic (READ_POINTS ``topics``, WRITE_POINTS ``values``) and the master's accepted writes
    are pushed as RECEIVE_WRITES, tagged with the caller's remote id. CLOSE_REMOTE stops serving a unit.
    """
    # Requests to units sharing a gateway queue behind one another (see ModbusClient), so a request may legitimately
    # wait for several other units' timeout-and-retry cycles before it runs. This bounds how long the IPC layer
    # waits before abandoning it; on expiry the running request is cancelled and the gateway lock released.
    DEFAULT_CALLBACK_TIMEOUT = 120.0

    def __init__(self, callback_timeout: float = DEFAULT_CALLBACK_TIMEOUT, **kwargs):
        # Level only: pymodbus_apply_logging_config would add its own StreamHandler, printing a second, plain copy
        # of every record to stderr beside the proxy's JSON log channel.
        logging.getLogger('pymodbus').setLevel(logging.INFO)
        super(ModbusProxy, self).__init__(**kwargs)
        self.clients: dict[str, ModbusClient] = {}
        self.listeners: dict[str, ModbusListener] = {}          # served endpoints, each serving one or more units
        # The caller's remote id (header version 2) -> (client key, unit id) it registered. Several remotes (unit ids)
        # share one client when they sit behind the same gateway connection. A served unit's key is its listener's
        # ('served:...').
        self.remotes: dict[UUID, tuple[str, int]] = {}
        # The settings each device connection was opened with, by client key: a later registration of another unit on
        # the same connection with different ones is warned about (one connection has one timeout).
        self.client_options: dict[str, dict] = {}
        self._background: set[asyncio.Task] = set()        # tasks in flight, held so none is collected early

        for name in ('REGISTER_REMOTE', 'REGISTER_DEVICE'):
            self.register_callback(self.register_device_endpoint, name, provides_response=True, timeout=callback_timeout)
        self.register_callback(self.read_points_endpoint, 'READ_POINTS', provides_response=True, timeout=callback_timeout)
        self.register_callback(self.write_points_endpoint, 'WRITE_POINTS', provides_response=True, timeout=callback_timeout)
        self.register_callback(self.close_remote_endpoint, 'CLOSE_REMOTE', provides_response=True, timeout=callback_timeout)
        self.register_callback(self.configure_registers_endpoint, 'CONFIGURE_REGISTERS', provides_response=True,
                               timeout=callback_timeout)
        self.register_callback(self.read_registers_endpoint, 'READ_REGISTERS', provides_response=True,
                               timeout=callback_timeout)
        self.register_callback(self.write_registers_endpoint, 'WRITE_REGISTERS', provides_response=True,
                               timeout=callback_timeout)
        # Other function codes and health, all resolved to the caller's client and unit like a read.
        for name, handler in (('READ_DEVICE_INFORMATION', self.device_information_endpoint),
                              ('READ_EXCEPTION_STATUS', self.exception_status_endpoint),
                              ('DIAGNOSTICS', self.diagnostics_endpoint), ('FILE_RECORD', self.file_record_endpoint),
                              ('CLIENT_STATUS', self.client_status_endpoint)):
            self.register_callback(handler, name, provides_response=True, timeout=callback_timeout)

    @callback
    async def register_device_endpoint(self, headers, raw_message: bytes):
        """Endpoint for registering a Modbus device.

        Payload: device_address, device_type, and any pymodbus client options (port, timeout, retries, ...).
        May also carry the CONFIGURE_REGISTERS fields (unit_id, tables, max_gap, clear_others) to declare the
        device's register data types in the same round trip. The caller's remote id (header version 2) is remembered
        with the client and unit id; it is how every later request from that caller names them.
        """
        message = json.loads(raw_message.decode('utf8'))
        remote_id = getattr(headers, 'remote_id', None)
        if remote_id is None:
            return serialize({'results': {}, 'errors': {'device': 'Registration needs the remote id in its header (version 2).'}})
        role = ROLES.get(str(message.pop('role', None) or 'master').lower())
        if role is None:
            return serialize({'results': {}, 'errors': {'device': 'Unknown role; expected master or slave.'}})
        if role == 'slave':
            return await self._register_served(remote_id, message)
        if 'device_address' not in message:
            return serialize({'results': {}, 'errors': {'device': 'Registering a device to reach needs a device_address.'}})
        device_address = message.pop('device_address')
        transport_protocol = message.pop('device_type')
        client_key = self._get_client_key(device_address, transport_protocol, message)
        if not client_key:
            return serialize({'results': {}, 'errors': {'device': f"Unsupported device type: {transport_protocol}"}})
        tables = message.pop('tables', None)
        configure_args = {k: message.pop(k) for k in ('unit_id', 'max_gap', 'clear_others') if k in message}
        try:
            unit_id = int(configure_args.get('unit_id', 1))
            options = {k: v for k, v in message.items() if k != 'remote_id'}
            if client_key not in self.clients:
                self.clients[client_key] = await ModbusClient.create(device_address, transport_protocol, **message)
                self.client_options[client_key] = options
            else:
                self._warn_settings_differ(client_key, unit_id, options, self.client_options.get(client_key, {}))
            self._claim(remote_id, (client_key, unit_id))
            results = {'client': client_key}
            if tables is not None:
                results.update(self.clients[client_key].configure_registers(tables, **configure_args))
            return serialize({'results': results, 'errors': {}})
        except Exception as e:
            _log.warning(f"Failed to register Modbus device {device_address}: {e}")
            return serialize({'results': {}, 'errors': {'device': str(e)}})

    LISTENER_FIELDS = ('cert_path', 'key_path', 'ca_path', 'client_auth', 'baudrate', 'bytesize', 'parity', 'stopbits')

    @staticmethod
    def listener_endpoint(message: dict) -> tuple[str, str, int | None]:
        """``(transport, address, port)`` of the endpoint a slave registration names: a socket (``bind_host``,
        ``port``) for tcp, udp and tls, the serial port device (``device_address``) for serial."""
        transport = str(message.get('transport_protocol') or message.get('device_type') or 'tcp').lower().strip()
        if transport == 'serial':
            return transport, str(message.get('device_address') or message.get('bind_host') or ''), None
        port = message.get('port')
        # No default bind address: serving master-writable registers on every interface (0.0.0.0) has to be asked for.
        return transport, str(message.get('bind_host') or ''), None if port in (None, '') else int(port)

    async def _register_served(self, remote_id: UUID, message: dict):
        """Serve a Modbus unit (role ``slave``). Payload: ``transport_protocol`` (tcp, udp, tls or serial; tcp by
        default), ``bind_host`` and ``port`` (or ``device_address`` and the serial settings), the TLS files, ``unit_id``,
        ``tables`` (per table, spec rows with ``topic``, ``remote_writable`` and ``initial_value``) and optionally
        ``values`` (the caller's current values, applied ahead of the rows' starting values to a unit this process
        holds nothing for). Units registered on the same endpoint share one listener. Reply: ``{'server': key,
        'unit_id': n, 'configured': ..., 'seeded': n, 'port': bound port}``; everything held is pushed as well."""
        listener = unit = None
        fresh_listener = fresh_unit = False
        try:
            transport, address, port = self.listener_endpoint(message)
            key = ModbusListener.key(transport, address, port)
            unit_id = int(message.get('unit_id', 1))
            listener = self.listeners.get(key)
            fresh_listener = listener is None
            settings = {k: message[k] for k in self.LISTENER_FIELDS if message.get(k) not in (None, '')}
            if fresh_listener:
                if not address:
                    raise ValueError('A served Modbus unit needs bind_host (tcp, udp, tls) or device_address (serial).')
                listener = ModbusListener(transport, address, port, **settings)
                listener.settings = settings
            else:
                self._warn_settings_differ(key, unit_id, settings, getattr(listener, 'settings', {}))
            unit = listener.units.get(unit_id)
            fresh_unit = unit is None
            if fresh_unit:
                unit = ServedUnit(unit_id)
                unit.push = partial(self._push, unit)
            unit.remote_id = remote_id
            configured = unit.configure_points(message.get('tables') or {})
            listener.add_unit(unit)
            await listener.start({unit_id: message.get('values') or {}})
        except Exception as e:      # a bad row, or whatever the listener's bind raised
            _log.warning(f'Failed to serve Modbus unit: {e}')
            if listener is not None and fresh_listener:
                await listener.stop()
            elif listener is not None and fresh_unit and unit is not None:
                listener.remove_unit(unit.unit_id)              # the other units on the listener keep being served
                if listener.server is None:
                    try:
                        await listener.start()
                    except Exception as restart_error:    # pragma: no cover
                        _log.warning(f'Unable to restart the listener without the failed unit: {restart_error}')
            return serialize({'results': {}, 'errors': {'device': str(e)}})
        self.listeners[key] = listener
        self._claim(remote_id, (key, unit_id))
        task = self.loop.create_task(unit.push_all())     # the platform gets everything the unit holds
        self._background.add(task)
        task.add_done_callback(self._background.discard)
        return serialize({'results': {'server': key, 'unit_id': unit_id, 'configured': configured, 'seeded': unit.seeded,
                                      'port': listener.bound_port}, 'errors': {}})

    async def _push(self, unit: ServedUnit, values: dict):
        """Send a master's accepted writes to the manager, keyed by topic and tagged with the caller's remote id."""
        peer = self.peers.get(self.manager)
        if peer is None:    # pragma: no cover
            return
        await self.send(peer, ProtocolProxyMessage(method_name='RECEIVE_WRITES', payload=serialize(values),
                                                   remote_id=unit.remote_id))

    def _served(self, headers, action: str) -> ServedUnit | None:
        remote_id = getattr(headers, 'remote_id', None)
        registered = self.remotes.get(remote_id) if remote_id else None
        listener = self.listeners.get(registered[0]) if registered else None
        unit = listener.units.get(registered[1]) if listener is not None else None
        if unit is None:
            _log.warning(f'Failed to {action}: remote {remote_id} has no served unit.')
        return unit

    @callback
    async def read_points_endpoint(self, headers, raw_message: bytes):
        """The current served values of ``topics`` (all registered points when omitted)."""
        message = json.loads(raw_message.decode('utf8'))
        served = self._served(headers, 'read points')
        if served is None:
            return serialize({'results': {}, 'errors': {'device': 'No served unit for this remote.'}})
        results, errors = await served.read(message.get('topics'))
        return serialize({'results': results, 'errors': errors})

    @callback
    async def write_points_endpoint(self, headers, raw_message: bytes):
        """Store ``values`` (``{topic: value}``) in the served registers."""
        message = json.loads(raw_message.decode('utf8'))
        served = self._served(headers, 'write points')
        if served is None:
            return serialize({'results': {}, 'errors': {'device': 'No served unit for this remote.'}})
        results, errors = await served.write(message.get('values') or {})
        return serialize({'results': results, 'errors': errors})

    def _claim(self, remote_id: UUID, registered: tuple[str, int]) -> None:
        """Route ``registered`` (a connection or listener key and a unit id) to ``remote_id``. Another remote id that
        held it is dropped: the caller registered again (a driver restart gives each interface a new id), and a later
        request or CLOSE_REMOTE under the old id must not reach the unit."""
        for other, held in list(self.remotes.items()):
            if held == registered and other != remote_id:
                del self.remotes[other]
                _log.info(f'{registered[0]} unit {registered[1]}: registered again under remote {remote_id};'
                          f' remote {other} no longer reaches it.')
        self.remotes[remote_id] = registered

    def _warn_settings_differ(self, key: str, unit_id: int, given: dict, held: dict) -> None:
        """Warn when a unit registers on an existing connection or listener with settings it was not opened with. The
        connection keeps its settings: the units on it share them."""
        differing = sorted(k for k in given.keys() | held.keys() if given.get(k) != held.get(k))
        if not differing:
            return
        others = sorted({u for k, u in self.remotes.values() if k == key and u != unit_id})
        shown = ', '.join(f'{k}={given.get(k)!r} (in use: {held.get(k)!r})' for k in differing)
        if others:
            _log.warning(f'{key}: unit {unit_id} registers with {shown}. The connection, shared with units {others},'
                         f' keeps the settings it was opened with; configure every unit on it alike.')
        else:
            _log.warning(f'{key}: unit {unit_id} registers again with {shown}. The connection keeps the settings it was'
                         f' opened with until it is closed.')

    async def stop(self):
        """Close every device connection and served listener before the IPC stops, so nothing is left for the
        interpreter to reclaim with a ResourceWarning."""
        for client in list(self.clients.values()):
            try:
                client.close()
            except Exception as e:  # pragma: no cover
                _log.debug(f'Error closing a Modbus client on stop: {e}')
        self.clients.clear()
        self.client_options.clear()
        for listener in list(self.listeners.values()):
            try:
                await listener.stop()
            except Exception as e:  # pragma: no cover
                _log.debug(f'Error stopping a served listener on stop: {e}')
        self.listeners.clear()
        self.remotes.clear()
        await super(ModbusProxy, self).stop()

    @callback
    async def close_remote_endpoint(self, headers, raw_message: bytes):
        """Forget the caller's unit. A served unit stops being served; the listener stays up for other units and stops
        with its last one. A device connection is closed when no other remote uses it."""
        remote_id = getattr(headers, 'remote_id', None)
        registered = self.remotes.pop(remote_id, None) if remote_id else None
        if registered and registered[0] in self.clients:
            if not any(k == registered[0] for k, _ in self.remotes.values()):
                self.clients.pop(registered[0]).close()
                self.client_options.pop(registered[0], None)
            return serialize({'results': {'closed': True}, 'errors': {}})
        listener = self.listeners.get(registered[0]) if registered else None
        unit = listener.remove_unit(registered[1]) if listener is not None else None
        if unit is not None:
            if listener.units:
                await listener.start()
            else:
                await listener.stop()
                self.listeners.pop(registered[0], None)
        return serialize({'results': {'closed': unit is not None}, 'errors': {}})

    @callback
    async def configure_registers_endpoint(self, headers, raw_message: bytes):
        """Endpoint for declaring the data types of registers on a Modbus device the caller registered.

        Payload: tables, [unit_id] (default: the registered unit), [max_gap], [clear_others].
        tables maps a table name ('coil', 'discrete_input', 'holding', 'input') to a list of specs, each
        {address, data_type, [count], [word_order], [string_encoding]}. Pads are specs with data_type 'pad'.
        Each listed table is replaced whole. Other tables on the unit are kept unless clear_others is true.
        """
        message = json.loads(raw_message.decode('utf8'))
        client, unit_id = self._resolve(headers, message, 'configure')
        if client is None:
            return serialize({'results': {}, 'errors': {'device': 'Client not found'}})
        try:
            results = client.configure_registers(message.get('tables', {}),
                                                 unit_id=unit_id,
                                                 max_gap=message.get('max_gap'),
                                                 clear_others=message.get('clear_others', False))
            return serialize({'results': results, 'errors': {}})
        except (ValueError, TypeError, KeyError, AttributeError) as e:
            _log.warning(f"Failed to configure Modbus registers for remote {getattr(headers, 'remote_id', None)}: {e}")
            return serialize({'results': {}, 'errors': {'configure': str(e)}})

    @callback
    async def read_registers_endpoint(self, headers, raw_message: bytes):
        """Endpoint for reading registers from a Modbus device.

        Payload: [queries], [register_map], [decode], [unit_id] (default: the registered unit). With decode true,
        values are decoded using the map declared via CONFIGURE_REGISTERS, and queries may be omitted to read the
        whole map in the fewest requests.
        """
        message = json.loads(raw_message.decode('utf8'))
        client, unit_id = self._resolve(headers, message, 'read')
        if client is None:
            return None
        queries: Iterable[tuple[int, int]] | None = message.pop('queries', None)
        register_map: str = message.pop('register_map', 'holding')
        decode: bool = message.pop('decode', False)
        try:
            result = await client.read(queries, register_map, unit_id, decode=decode, **message)
        except ValueError as e:
            result = {'results': {} if decode else [], 'errors': {'read': str(e)} if decode else [str(e)]}
        return serialize(result)

    @callback
    async def write_registers_endpoint(self, headers, raw_message: bytes):
        """Endpoint for writing registers to a Modbus device.

        Payload: queries, [register_map], [encode], [write_mode], [unit_id] (default: the registered unit). With
        encode true, each query's value is encoded using the map declared via CONFIGURE_REGISTERS. write_mode is
        'auto' (FC06/FC05 for one register or coil, FC16/FC15 for more, learning what the unit refuses), 'single' or
        'multiple'.
        """
        message = json.loads(raw_message.decode('utf8'))
        client, unit_id = self._resolve(headers, message, 'write')
        if client is None:
            return None
        queries: Iterable[tuple[int, int, list]] = message.pop('queries', [])
        register_map: str = message.pop('register_map', 'holding')
        encode: bool = message.pop('encode', False)
        write_mode: str = message.pop('write_mode', 'auto')
        try:
            result = await client.write(queries, register_map, unit_id, encode=encode, write_mode=write_mode, **message)
        except ValueError as e:
            result = {'results': [], 'errors': [str(e)]}
        return serialize(result)

    @callback
    async def device_information_endpoint(self, headers, raw_message: bytes):
        """FC43/14: payload [read_code] (1 basic, 2 regular, 3 extended, 4 one object), [object_id], [unit_id]."""
        message = json.loads(raw_message.decode('utf8'))
        client, unit_id = self._resolve(headers, message, 'read device information')
        if client is None:
            return serialize({'results': {}, 'errors': {'device_information': 'Client not found'}})
        return serialize(await client.device_information(int(message.get('read_code', 1)), int(message.get('object_id', 0)), unit_id))

    @callback
    async def exception_status_endpoint(self, headers, raw_message: bytes):
        """FC07: the unit's eight exception status bits. Payload: [unit_id]."""
        message = json.loads(raw_message.decode('utf8'))
        client, unit_id = self._resolve(headers, message, 'read exception status')
        if client is None:
            return serialize({'results': {}, 'errors': {'exception_status': 'Client not found'}})
        return serialize(await client.exception_status(unit_id))

    @callback
    async def diagnostics_endpoint(self, headers, raw_message: bytes):
        """FC08 sub-functions, FC17 report server id, FC11/FC12 event counter and log. Payload: function (a name from
        the client's DIAGNOSTIC_FUNCTIONS), [arguments] for the request, [unit_id]."""
        message = json.loads(raw_message.decode('utf8'))
        client, unit_id = self._resolve(headers, message, 'run diagnostics')
        if client is None:
            return serialize({'results': {}, 'errors': {'diagnostics': 'Client not found'}})
        function = message.get('function')
        if not function:
            return serialize({'results': {}, 'errors': {'diagnostics': "Payload needs 'function'."}})
        return serialize(await client.diagnostics(str(function), unit_id, **(message.get('arguments') or {})))

    @callback
    async def file_record_endpoint(self, headers, raw_message: bytes):
        """FC20/FC21: payload action ('read' or 'write'), records (file_number, record_number, record_length,
        [record_data]), [unit_id]."""
        message = json.loads(raw_message.decode('utf8'))
        client, unit_id = self._resolve(headers, message, 'access file records')
        if client is None:
            return serialize({'results': {}, 'errors': {'file_record': 'Client not found'}})
        return serialize(await client.file_record(str(message.get('action', 'read')), message.get('records') or [], unit_id))

    @callback
    async def client_status_endpoint(self, headers, raw_message: bytes):
        """Health of the caller's connection and unit: request counters, exception responses by code, timeouts,
        reconnects, the last error, and the write functions the unit has refused. Payload: [unit_id]."""
        message = json.loads(raw_message.decode('utf8'))
        client, unit_id = self._resolve(headers, message, 'report status')
        if client is None:
            return serialize({'results': {}, 'errors': {'status': 'Client not found'}})
        return serialize({'results': client.status(unit_id), 'errors': {}})

    def _resolve(self, headers, message: dict, action: str) -> tuple[ModbusClient | None, int]:
        """The client and unit id a request concerns, by the remote id in its header.

        A payload ``unit_id`` overrides the registered one; stray identity fields in the payload are discarded so the
        remainder can be passed on as request options.
        """
        remote_id = getattr(headers, 'remote_id', None)
        for stale in ('device_address', 'device_type', 'port'):
            message.pop(stale, None)
        registered = self.remotes.get(remote_id) if remote_id else None
        if registered is None:
            _log.warning(f'Failed to {action} modbus registers: remote {remote_id} has no registered device.')
            return None, 1
        client_key, unit_id = registered
        client = self.clients.get(client_key)
        if client is None:
            _log.warning(f'Failed to {action} modbus registers: the client for remote {remote_id} is gone.')
        return client, int(message.pop('unit_id', unit_id))

    @staticmethod
    def _get_client_key(device_address: str, transport_protocol: str, message: dict) -> str:
        """Identify the client (i.e., the gateway connection) a message refers to. Empty for unknown transports."""
        transport = transport_protocol.lower().strip()
        match transport:
            case 'serial':
                return f'serial:{device_address}'
            case 'tcp' | 'udp':
                return f"{transport}:{device_address}:{message.get('port', 502)}"
            case 'tls':
                return f"tls:{device_address}:{message.get('port', 802)}"
            case _:
                _log.error(f"Unsupported transport protocol: {transport_protocol}")
                return ''

