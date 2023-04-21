from typing import Optional

from stardos_interfaces.msg import NodeHeartbeat

class BitArray:
	"""
	Stores an array of bits using bitwise operations on an underlying integer
	"""

	def __init__(self, size: int):
		self.size = size
		self.data = 0

	def __setitem__(self, index: int, value: bool):
		if index < 0 or index >= self.size:
			raise IndexError(f'Index {index} out of range')
		if value:
			self.data |= (1 << index)
		else:
			self.data &= ~(1 << index)

	def __getitem__(self, index: int) -> bool:
		if index < 0 or index >= self.size:
			raise IndexError(f'Index {index} out of range')
		return (self.data & (1 << index)) != 0

	def __str__(self):
		return bin(self.data)

	def __repr__(self):
		return str(self)

	def to_bytes(self) -> bytes:
		return self.data.to_bytes(self.size // 8, byteorder='big')

	@staticmethod
	def from_bytes(data: bytes) -> 'BitArray':
		result = BitArray(len(data) * 8)
		result.data = int.from_bytes(data, byteorder='big')
		return result

class ProcessingError(Exception):

	def __init__(self, message: str, set_state: Optional[int] = None, set_warning: Optional[int] = None):
		super().__init__(message)
		self.message = message
		self.set_state = set_state
		self.warning = set_warning

	def update_state(self, state: NodeHeartbeat):
		if self.set_state is not None:
			state.state = self.set_state
		if self.set_warning is not None:
			bits = BitArray(32)
			bits.data = state.errors
			bits[self.warning] = True
			state.errors = bits.data

	def __str__(self):
		return f'Processing error: {self.message}'
