import enum

class StateEnum(enum.IntEnum):
	PRIMARY_OPERATION = 10
	SECONDARY_OPERATION = 11
	READY_STATE_GENERIC = 12

def is_error_state(state: int) -> bool:
	return state <= -1

def is_initialization_state(state: int) -> bool:
	return 0 <= state <= 9

def is_running_state(state: int) -> bool:
	return state == 10 or state == 11

def is_ready_state(state: int) -> bool:
	return state >= 12
