import os
from collections import deque
from threading import Lock, Semaphore, Thread
import time

from shutil import move

from pylibstardos.stardos_node import StardosNode

from stardos_interfaces.msg import SensorData, Control

from typing import Optional

import rclpy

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

		# The shutdown topic is in the same namespace as the input topic but called "exit"
		shutdown_topic = '/'.join(self.args["input"].split("/")[:-1]) + "/exit"

		self.shutdown_subscription = self.create_subscription(
			Control,
			shutdown_topic,
			self.__shutdown_callback,
			10)

		self.shutdown_publisher = self.create_publisher(
			Control,
			"exit",
			10)

		self.data_subscription = self.create_subscription(
			SensorData,
			self.args["input"],
			self.processing_request_received_callback,
			100)

		self.data_publisher = self.create_publisher(
			SensorData,
			"data",
			100)

		self.exit_request: Optional[Control] = None
		self.__exit_poll_timer = None

		self.warned_about_publishing = False

		self.work_queue: deque[SensorData] = deque()
		self.work_queue_mutex = Lock()
		self.work_queue_sem = Semaphore(0)

		self.work_thread = Thread(target=PipelineNode.work_function, args=(self,), daemon=True)
		self.work_thread.start()

	def __shutdown_callback(self, msg: Control):
		self.get_logger().info("Got shutdown request")
		self.exit_request = msg
		# Post to the semaphore to wake up the worker thread
		self.work_queue_sem.release()
		# Start watching for the worker thread to exit
		self.__exit_poll_timer = self.create_timer(1, self.__exit_poll_callback)

	def __exit_poll_callback(self):
		if not self.work_thread.is_alive():
			self.get_logger().info("Worker thread exited")
			self.destroy_node()
			rclpy.shutdown()
			
	def process(self, data: SensorData) -> None:
		self.get_logger().warn("process needs to be overridden")

	def processing_error(self, data: SensorData, error: Exception) -> None:
		# Log the error
		self.get_logger().error("Exception while processing data: " + str(error))
		with self.state_mutex:
			self.heartbeat_message.errors += 1
			
		# Create the error directory if it does not exist
		if not self.created_error_dir:
			os.makedirs(self.data_err_path, exist_ok=True)
			self.created_error_dir = True

		for datum in data.content:
			if os.path.isfile(datum):
				# If the datum is a file, move it to the error directory
				move(datum, self.data_err_path)
			if not os.path.isabs(datum):
				# If the datum is not a file, it is some kind of string-encoded data.
				# We can log it for now.
				# TODO: Write this to a file or database or something
				self.get_logger().error("Error processing data: " + datum)

	def work_function(self) -> None:

		while True:

			# Start time measurement (we want the entire processing time, not just the time spent in the processing function)
			before_time = time.time_ns()

			# Acquire semaphore
			self.work_queue_sem.acquire()

			# Check if we have work to do
			with self.work_queue_mutex:
				if len(self.work_queue) == 0 and self.exit_request is not None:
					self.get_logger().info("Exiting work thread")
					self.shutdown_publisher.publish(self.exit_request)
					self.cleanup()
					return
				elif len(self.work_queue) == 0:
					self.get_logger().error("Work queue is empty but we have not received an exit request. Did someone release the semaphore without adding work to the queue?")
					continue

			# Get work
			with self.work_queue_mutex:
				data = self.work_queue.popleft()
				queue_length = len(self.work_queue)

			# Update heartbeat with new queue length
			with self.state_mutex:
				self.heartbeat_message.queue_length = queue_length

			# Process work
			try:
				result = self.process(data)
			except Exception as e:
				self.processing_error(data, e)
			else:
				# If the processing function returned nothing, it means that the data was already published
				# and we don't need to do anything else. Otherwise, we need to publish the result.
				if result is None and not self.warned_about_publishing:
					# This is now handled by the library, issue a warning
					# Don't clog up the logs with this warning, only do it once
					self.warned_about_publishing = True
					self.get_logger().warn("The process function should no longer publish data. Instead, it should return the data to publish. Update your code to return the data to publish instead of publishing it directly.")
				else if result is not None:
					# Create a new SensorData message to publish
					# The index and collected_at fields are unchanged, as they are defined by the capture
					# group and sensor respectively. The content is updated, and the metadata may be updated.
					new_data = SensorData(
						collected_at=data.collected_at,
						index=data.index,
					)
					if isinstance(result, tuple):
						# If the processing function returned a tuple, the first element is the content
						# and the second element is the metadata
						new_data.content = result[0]
						new_data.metadata = json.dumps(result[1])
					else:
						# Otherwise, the processing function returned the content and the metadata is unchanged
						data.content = result
						new_data.metadata = data.metadata

					# Publish the new data
					self.data_publisher.publish(data)
					# Ensure that input data is cleaned up
					for index, datum in enumerate(data.content):
						if datum == new_data.content[index]:
							# The data should be relocated during processing, log a warning
							self.get_logger().warn("Data was not relocated during processing")
						else:
							# The data was relocated, so we can delete the original
							# Note that this may happen in the processing function,
							# so there is no guarantee that the file still exists.
							# This is not an error, so we don't need to log anything.
							if os.path.isfile(datum):
								os.remove(datum)


			# End time measurement
			after_time = time.time_ns()
			performance = (after_time - before_time) // 1000000

			# Update state
			with self.state_mutex:
				self.heartbeat_message.performance = performance

	def processing_request_received_callback(self, msg: SensorData):
		self.get_logger().info("Got processing request")

		with self.work_queue_mutex:
			work_queue.append(msg)
			self.work_queue_sem.release()
			queue_length = len(self.work_queue)

		with self.state_mutex:
			self.heartbeat_message.requests += 1
			self.heartbeat_message.queue_length = queue_length
