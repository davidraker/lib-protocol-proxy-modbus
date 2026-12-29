"""The test parties in protocol_proxy.protocol.modbus.testing: a SunSpec device and master."""
from pathlib import Path

import pytest

from pymodbus.client import ModbusTcpClient
from pymodbus.exceptions import ModbusException

from protocol_proxy.protocol.modbus.testing import ModbusMaster, PointTable, SunSpecDevice

REGISTRY = """volttron_point_name,address,data_type,default_value
701_W,40084,int16,-1200
701_WhOut,40100,uint32,123456
701_Hz,40110,float32,60.01
1_Mn,40004,string[8],Acme
"""


@pytest.fixture
def device(tmp_path):
    registry = tmp_path / "registry.csv"
    registry.write_text(REGISTRY)
    d = SunSpecDevice(registry).start()
    yield d, registry
    d.stop()


def test_a_master_reads_the_registry_defaults(device):
    d, registry = device
    master = ModbusMaster(registry, d.host, d.port)
    assert master.read_point("701_W") == -1200
    assert master.read_point("701_WhOut") == 123456
    assert master.read_point("701_Hz") == pytest.approx(60.01, abs=1e-4)
    assert master.read_point("1_Mn") == "Acme"


def test_writes_are_recorded_and_readable_on_the_device(device):
    d, registry = device
    master = ModbusMaster(registry, d.host, d.port)
    master.write_point("701_W", 4321)
    master.write_point("701_WhOut", 70000)                   # two registers: one multi-register write
    assert d.get_point("701_W") == 4321 and d.writes_of("701_W") == [4321]
    assert d.get_point("701_WhOut") == 70000
    d.set_point("701_Hz", 59.5)                              # the test sets the device's state directly
    assert master.read_point("701_Hz") == pytest.approx(59.5)


def test_register_counts():
    assert PointTable.count_of("int16") == 1 and PointTable.count_of("UINT32") == 2
    assert PointTable.count_of("string[8]") == 4 and PointTable.count_of("string[7]") == 4


@pytest.fixture
def raw(device):
    d, _ = device
    client = ModbusTcpClient(d.host, port=d.port, timeout=3, retries=0)
    assert client.connect()
    yield client
    client.close()


def test_input_registers_read_the_same_words(device, raw):
    d, registry = device
    holding = raw.read_holding_registers(40084, count=1, device_id=1)
    inputs = raw.read_input_registers(40084, count=1, device_id=1)
    assert holding.registers == inputs.registers == PointTable.to_words("int16", -1200)


def test_addresses_and_function_codes_the_device_does_not_hold_are_refused(device, raw):
    d, registry = device
    assert raw.read_holding_registers(40090, count=1, device_id=1).exception_code == 2      # between two points
    assert raw.read_holding_registers(40084, count=10, device_id=1).exception_code == 2     # runs into the gap
    assert raw.read_coils(40084, count=1, device_id=1).exception_code == 1                  # ILLEGAL_FUNCTION
    master = ModbusMaster(registry, d.host, d.port)
    master.table.points["nowhere"] = (40090, "int16", 1)
    with pytest.raises(ModbusException, match="answered"):
        master.read_point("nowhere")


def test_a_multi_register_write_is_recorded_once_with_its_whole_value(device):
    d, registry = device
    ModbusMaster(registry, d.host, d.port).write_point("701_WhOut", 70000)
    assert d.writes_of("701_WhOut") == [70000] and d.writes_of("701_W") == []


def test_stop_is_idempotent_and_frees_the_port(device):
    d, registry = device
    d.stop()
    d.stop()
    with pytest.raises(ModbusException, match="cannot connect"):
        ModbusMaster(registry, d.host, d.port, timeout=1).read_point("701_W")


def test_the_sunspec_layout_scans_with_pysunspec2(tmp_path):
    sunspec2 = pytest.importorskip("sunspec2")
    from sunspec2.modbus.client import SunSpecModbusClientDeviceTCP
    device_json = Path(sunspec2.__file__).parent / "tests" / "test_data" / "inverter_123.json"
    if not device_json.exists():
        pytest.skip("this pysunspec2 build ships no test data")
    registry = tmp_path / "registry.csv"
    registry.write_text("volttron_point_name,address,data_type,default_value\n1_Mn,40004,string[32],Acme\n")
    d = SunSpecDevice(registry, device_json=device_json).start()
    try:
        scanner = SunSpecModbusClientDeviceTCP(slave_id=1, ipaddr=d.host, ipport=d.port, timeout=3)
        scanner.connect()
        try:
            scanner.scan()
            assert {1, 129} <= {k for k in scanner.models if isinstance(k, int)}
            assert scanner.common[0].Mn.value == "Acme"                  # the registry default beats the description
        finally:
            scanner.disconnect()
    finally:
        d.stop()
