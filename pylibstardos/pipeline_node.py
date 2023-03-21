import os
from collections import deque
from threading import Lock, Semaphore, Thread
import time

from pylibstardos.stardos_node import StardosNode

from stardos_interfaces.msg import SensorData

def extract_pipeline_config(config_in: dict):
	if "input" not in config_in:
		return None
	if "config" not in config_in:
		return None

	return config_in["input"], config_in["config"]


class PipelineNode(StardosNode):
	def __init__(self, name, data_out_path=None):
		super().__init__(name)
		if data_out_path == None:
			self.data_out_path = "/opt/stardos/tmp" + self.get_namespace()
		else:
			self.data_out_path = data_out_path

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

		self.thread_exit: bool = False

		self.work_queue: deque[SensorData] = deque()
		self.work_queue_mutex = Lock()
		self.work_queue_sem = Semaphore(0)

		self.work_thread = Thread(target=PipelineNode.work_function, args=(self,), daemon=True)
		self.work_thread.start()

	def process(self, data: SensorData) -> None:
		self.get_logger().warn("process needs to be overridden")

	def shutdown(self) -> bool:
		with self.work_queue_mutex:
			result = len(self.work_queue) == 0
		if not self.thread_exit:
			self.thread_exit = True
			self.work_queue_sem.release()
		return result

	def work_function(self) -> None:
		while True:
			self.work_queue_sem.acquire()
			self.get_logger().debug("acquired semaphore")

			self.get_logger().debug("getting a work order from the queue")
			with self.work_queue_mutex:
				if len(self.work_queue) == 0 and self.thread_exit:
					return
				data = self.work_queue.popleft()
				queue_length = len(self.work_queue)

			self.get_logger().debug("starting processing")
			before_time = time.time_ns()
			self.process(data)
			after_time = time.time_ns()

			performance = (after_time - before_time) // 1000000

			with self.state_mutex:
				self.heartbeat_message.performance = performance
				self.heartbeat_message.queue_length = queue_length

			self.get_logger().info("Finished processing")

	def processing_request_received_callback(self, msg: SensorData):
		self.get_logger().info("Got processing request")

		with self.state_mutex:
			self.heartbeat_message.requests += 1

			with self.work_queue_mutex:
				self.work_queue.append(msg)
				self.work_queue_sem.release()
				self.heartbeat_message.queue_length = len(self.work_queue)
