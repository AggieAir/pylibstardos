import os
from collections import deque
from threading import Lock, Semaphore, Thread
import time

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
		self.work_queue_mutex = Lock()
		self.work_queue_sem = Semaphore(0)

		self.work_thread = Thread(target=PipelineNode.work_function, args=(self,), daemon=True)
		self.work_thread.start()
	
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
        # If the datum is not an absolute path, it is some kind of string-encoded data.
        # We can log it for now.
        # TODO: Write this to a file
        self.get_logger().error("Error processing data: " + datum)

  def work_function(self) -> None:

    while True:

      # Start time measurement (we want the entire processing time, not just the time spent in the processing function)
      before_time = time.time_ns()

      # Acquire semaphore
      self.work_queue_sem.acquire()

      # Check if we have work to do
      with self.work_queue_mutex:
        if len(self.work_queue) == 0 and self.received_exit_request:
          self.get_logger().info("Exiting work thread")
          return
        elif len(self.work_queue) == 0:
          self.get_logger().error("Work queue is empty but we have not received an exit request. Did someone release the semaphore without adding work to the queue?")
          continue

      # Get work
      with self.work_queue_mutex:
        data = self.work_queue.popleft()

      # Process work
      try:
        self.process(data)
      except Exception as e:
        self.processing_error(data, e)

      # End time measurement
      after_time = time.time_ns()
      performance = (after_time - before_time) // 1000000

      # Update state
      with self.state_mutex:
        self.heartbeat_message.performance = performance
        with self.work_queue_mutex:
          self.heartbeat_message.queue_length = len(self.work_queue)
	
	def processing_request_received_callback(self, msg: SensorData):
		self.get_logger().info("Got processing request")

    with self.work_queue_mutex:
      work_queue.append(msg)
      self.work_queue_sem.release()
      queue_length = len(self.work_queue)

    with self.state_mutex:
      self.heartbeat_message.requests += 1
      self.heartbeat_message.queue_length = queue_length
