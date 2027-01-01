from role1_time.clock import NodeClock


def test_initial_lamport_value():
    clock = NodeClock()
    assert clock.current() == 0


def test_tick_increments_lamport_clock():
    clock = NodeClock()

    assert clock.tick() == 1
    assert clock.tick() == 2
    assert clock.tick() == 3


def test_update_uses_maximum_received_value_plus_one():
    clock = NodeClock()

    clock.tick()  # Local clock = 1

    assert clock.update(5) == 6
    assert clock.current() == 6


def test_update_when_local_value_is_greater():
    clock = NodeClock()

    clock.tick()
    clock.tick()
    clock.tick()

    assert clock.update(1) == 4


def test_clock_offset():
    clock = NodeClock()

    clock.set_offset_ms(5000)

    assert clock.offset_ms() == 5000