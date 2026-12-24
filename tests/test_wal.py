import struct

import pytest

from lsmdb.format import KIND_DELETE, KIND_PUT
from lsmdb.fs import MemFileSystem
from lsmdb.wal import HEADER_SIZE, WalWriter, decode_batch, encode_batch, scan_wal


def write_log(payloads):
    fs = MemFileSystem()
    fs.makedirs("/d")
    w = WalWriter(fs.create("/d/1.log"))
    for p in payloads:
        w.add_record(p, sync=True)
    w.close()
    return fs.read_bytes("/d/1.log")


def test_batch_roundtrip_with_unicode_and_empty_values():
    ops = [
        (KIND_PUT, "ключ-🔑".encode(), "значение\r\n".encode()),
        (KIND_DELETE, b"gone", b""),
        (KIND_PUT, b"", b""),
        (KIND_PUT, b"\x00\xff", b"\x00" * 1000),
    ]
    assert decode_batch(encode_batch(42, ops)) == (42, ops)


def test_records_roundtrip():
    payloads = [encode_batch(i, [(KIND_PUT, b"k%d" % i, b"v" * i)]) for i in range(1, 30)]
    scan = scan_wal(write_log(payloads))
    assert scan.payloads == payloads
    assert scan.problem is None and scan.dropped_bytes == 0


def test_empty_log_is_fine():
    scan = scan_wal(b"")
    assert scan.payloads == [] and scan.problem is None


def test_torn_final_record_at_every_possible_length():
    payloads = [encode_batch(i, [(KIND_PUT, b"key", b"value-%d" % i)]) for i in range(1, 4)]
    data = write_log(payloads)
    last_start = len(data) - HEADER_SIZE - len(payloads[-1])
    for cut in range(last_start + 1, len(data)):
        scan = scan_wal(data[:cut])
        assert scan.payloads == payloads[:2], cut
        assert scan.torn_tail and scan.good_bytes == last_start
        assert scan.dropped_bytes == cut - last_start


def test_damage_in_the_middle_is_not_called_a_torn_tail():
    payloads = [encode_batch(i, [(KIND_PUT, b"key", b"value-%d" % i)]) for i in range(1, 6)]
    data = bytearray(write_log(payloads))
    second = HEADER_SIZE + len(payloads[0])
    data[second + HEADER_SIZE + 3] ^= 0x10
    scan = scan_wal(bytes(data))
    assert scan.payloads == payloads[:1]
    assert scan.problem == "record checksum mismatch"
    assert scan.problem_offset == second and not scan.torn_tail


def test_checksum_covers_the_length_field():
    payloads = [
        encode_batch(1, [(KIND_PUT, b"a", b"bbbb")]),
        encode_batch(2, [(KIND_PUT, b"c", b"d")]),
    ]
    data = bytearray(write_log(payloads))
    (length,) = struct.unpack_from("<I", data, 4)
    struct.pack_into("<I", data, 4, length - 1)  # a shorter record would still parse
    scan = scan_wal(bytes(data))
    assert scan.payloads == [] and scan.problem is not None


def test_absurd_length_does_not_allocate_or_crash():
    data = struct.pack("<II", 0, 0xFFFFFFFF) + b"x" * 10
    scan = scan_wal(data)
    assert scan.payloads == [] and scan.torn_tail


def test_skipping_checksums_accepts_damage():
    # This is what the planted "skip-crc" bug does; the default must not.
    payloads = [encode_batch(1, [(KIND_PUT, b"key", b"value")])]
    data = bytearray(write_log(payloads))
    data[-1] ^= 1
    assert scan_wal(bytes(data)).payloads == []
    assert len(scan_wal(bytes(data), verify_checksums=False).payloads) == 1


@pytest.mark.parametrize(
    "payload",
    [
        b"",
        b"\x00" * 5,
        struct.pack("<QI", 1, 1),  # promises one operation, has none
        struct.pack("<QI", 1, 1) + struct.pack("<BHI", 9, 0, 0),  # unknown kind
        struct.pack("<QI", 1, 1) + struct.pack("<BHI", 1, 5, 0) + b"ab",  # key cut short
        encode_batch(1, [(KIND_PUT, b"k", b"v")]) + b"extra",
    ],
)
def test_decode_batch_rejects_malformed(payload):
    with pytest.raises(ValueError):
        decode_batch(payload)


def test_unsynced_record_is_lost_in_a_power_cut_and_synced_is_not():
    fs = MemFileSystem()
    fs.makedirs("/d")
    w = WalWriter(fs.create("/d/1.log"))
    fs.sync_dir("/d")
    w.add_record(b"first", sync=True)
    w.add_record(b"second", sync=False)
    fs.crash(lose_all_unsynced=True)
    assert scan_wal(fs.read_bytes("/d/1.log")).payloads == [b"first"]
