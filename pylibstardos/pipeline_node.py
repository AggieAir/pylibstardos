import os
from collections import deque
import sys
from threading import Lock, Semaphore, Thread
import time
import traceback

from shutil import move

from pylibstardos.stardos_node import StardosNode

from stardos_interfaces.msg import SensorData

def extract_pipeline_config(config_in: dict):
	if "input" not in config_in:
		return None
	if "config" not in config_in:
		return None

	return config_in["input"], config_in["config"]


class PipelineNode(StardosNode):
	def __init__(self, name, data_out_path=None, data_err_path=None):
		super().__init__(name)

		self.data_out_path = data_out_path or f'/opt/stardos/tmp{self.get_namespace()}'
		self.data_err_path = data_err_path or f'/opt/stardos/data/errors/{self.get_namespace()}'

		self.created_error_dir = False

		os.makedirs(self.data_out_path, exist_ok=True)

		self.data_subscription = self.create_subscription(
			SensorData,
			self.args["input"],
			self.processing_request_received_callback,
			100)

		self.data_publisher = self.create_publisher(
			SensorData,
			"data",
			100)

		self.received_exit_request: bool = False

		self.work_queue: deque[SensorData] = deque()
		self.work_queue_sem = Semaphore(0)
		self.work_queue_lock = Lock()

		self.work_thread = Thread(target=PipelineNode.work_function, args=(self,), daemon=True)
		self.work_thread.start()
	
	def process(self, data: SensorData) -> None:
		self.get_logger().warn("process needs to be overridden")

	def processing_error(self, data: SensorData, error: Exception) -> None:
		# Log the error
		self.get_logger().error("Exception while processing data: " + str(error))
		self.get_logger().error('\n'.join(traceback.format_exception(*sys.exc_info())))
		with self.state_mutex:
			self.heartbeat_message.errors += 1
		
		# Create the error directory if it does not exist
		if not self.created_error_dir:
			os.makedirs(self.data_err_path, exist_ok=True)
			self.created_error_dir = True

		for datum in data.content:
			if os.path.isfile(datum):
				# If the datum is a file, move it to the error directory
				try:
					move(datum, self.data_err_path)
				except OSError as e:
					self.get_logger().error(f"Error moving file to error directory, data will be lost. Errno: {e.errno}, Error: {e.strerror}")
				except Exception as e:
					self.get_logger().error(f"Error moving file to error directory, data will be lost. Error: {e}")
					try:
						os.remove(datum)
					except OSError as e:
						self.get_logger().error(f"Error removing file, possible permissions issue. Ramdisk overflow is possible. Errno: {e.errno}, Error: {e.strerror}")
					except Exception as e:
						self.get_logger().error(f"Error removing file, possible permissions issue. Ramdisk overflow is possible. Error: {e}")
			else:
				# If the datum is not an absolute path, it is some kind of string-encoded data.
				# We can log it for now.
				# TODO: Write this to a file
				self.get_logger().error("Error processing data: " + datum)

	def work_function(self) -> None:

		while True:


			# Acquire semaphore
			self.work_queue_sem.acquire()

			# Start time measurement (we want the entire processing time, not just the time spent in the processing function)
			before_time = time.time_ns()

			# Check if we have work to do
			try:
				with self.work_queue_lock:
					data = self.work_queue.popleft()
			except IndexError:
				if self.received_exit_request:
					self.get_logger().info("Exiting work thread")
					return
				else:
					self.get_logger().warn("Work queue is empty but we have not received an exit request. Did someone release the semaphore without adding work to the queue?")
					continue

			# Process work
			try:
				self.process(data)
			except Exception as e:
				self.processing_error(data, e)

			# End time measurement
			after_time = time.time_ns()
			performance = min(65535, (after_time - before_time) // 1000000)

			# Update state
			with self.state_mutex:
				# We need to acquire the lock to update the state
				self.heartbeat_message.performance = performance
				with self.work_queue_lock:
					# queue_length is only 8 bits, so we need to cap it at 255. StarCommand
					# will render any queue length of 255 as "255+".
					self.heartbeat_message.queue_length = min(len(self.work_queue), 255)
	
	def processing_request_received_callback(self, msg: SensorData):
		self.get_logger().info("Got processing request")

		with self.work_queue_lock:
			self.work_queue.append(msg)
			queue_length = len(self.work_queue)
		self.work_queue_sem.release()

		with self.state_mutex:
			# We need to acquire the lock to update the state
			self.heartbeat_message.requests += 1
			self.heartbeat_message.queue_length = queue_length
