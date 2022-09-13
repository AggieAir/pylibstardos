import os
import enum
import shutil
from typing import Tuple

class FilesystemStateEnum(enum.IntEnum):
	MISSING_FILE = -1
	DIRECTORY_NOT_FOUND = -2
	PERMISSION_ERROR = -3
	FILE_EXISTS = -4

def safe_fs_op(func, *args, **kwargs) -> Tuple[bool, bool, FilesystemStateEnum]:
	try:
		func(*args, **kwargs)
	except FileExistsError as e:
		fail = True
	except FileNotFoundError as e:
		if str(e.filename) == str(infile):
			if os.access(self.source_directory, os.R_OK):
				next_state = Camera.State.MISSING_FILE
			else:
				next_state = Camera.State.DIRECTORY_NOT_FOUND
		elif str(e.filename) == str(outfile):
			next_state = Camera.State.DIRECTORY_NOT_FOUND

		fail = True
		publish = False
	except PermissionError as e:
		next_state = Camera.State.PERMISSION_ERROR

		fail = True
		publish = False

