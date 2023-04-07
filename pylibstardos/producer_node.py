from pylibstardos.stardos_node import StardosNode

import json
from datetime import datetime

import os
from os.path import dirname
from pathlib import Path

from stardos_interfaces.msg import Control
from stardos_interfaces.msg import SensorData

from threading import Lock, Thread, Semaphore

from typing import Optional

import rclpy

class ProducerNode(StardosNode):
	def __init__(self, name):
		super().__init__(name)
		self.data_out_path = Path("/opt/stardos/tmp" + self.get_namespace())

		os.makedirs(self.data_out_path, 0o777, True)
		
		capture_group = dirname(dirname(self.get_namespace()))

		self.get_logger().info("setting up camera pub/sub")
		self.data_subscription = self.create_subscription(
			Control,
			capture_group + "/capture",
			self.__capture_callback,
			100)

		self.shutdown_subscription = self.create_subscription(
			Control,
			'/mission_shutdown',
			self.__shutdown_callback,
			10)

		self.data_publisher = self.create_publisher(
			SensorData,
			"data",
			100)

		self.shutdown_publisher = self.create_publisher(
			Control,
			'exit',
			10)

		self.exit_request: Optional[Control] = None
		self.__exit_poll_timer = None

		self.current_request: Optional[Control] = None
		self.request_mutex = Lock()
		self.capture_semaphore = Semaphore(0)

		self.capture_thread = Thread(target=self.__capture_thread, args=(self,), daemon=True)
		self.capture_thread.start()

	def capture(self, data: Control) -> tuple[str[], dict]:
		self.get_logger().warn("capture needs to be overridden")

	def __capture_thread(self):
		while True:

			# Wait for a capture request
			self.capture_semaphore.acquire()

			# Get the request
			with self.request_mutex:
				if self.current_request is None and self.exit_request is None:
					# This should never happen
					self.get_logger().error("capture semaphore was acquired, but no request was present. Did someone post to the semaphore without setting the request?")
					continue
				elif self.exit_request is not None:
					# We're shutting down
					self.get_logger().info("shutting down")
					self.shutdown_publisher.publish(self.exit_request)
					self.cleanup()
					self.destroy_node()
					rclpy.shutdown()
					return
				# We have a request
				request = self.current_request
				self.current_request = None

			try:
				result = self.capture(request)
			except Exception as e:
				self.get_logger().error("capture() raised an exception: " + str(e))
				with self.state_mutex:
					self.heartbeat_message.errors += 1
				continue
			else:
				self.get_logger().debug("capture() returned successfully")
				if result is None:
					# Capture method is still using the old system.
					# Assume that the data has already been published.
					# Also fix the requests counter.
					with self.state_mutex:
						self.heartbeat_message.requests -= 1
					continue
				if type(result) is tuple:
					content, metadata = result

					# Publish the data
					data = SensorData(
						content=content,
						metadata=json.dumps(metadata),
						index=data.index,
						collected_at=int(datetime.now().timestamp() * 1000)
					)
					self.data_publisher.publish(data)
				else:
					self.get_logger().error("capture() must return a tuple of (content, metadata) or None")
					with self.state_mutex:
						self.heartbeat_message.errors += 1
			

	def __capture_callback(self, request: Control):
		self.get_logger().info("capturing data")

		with self.state_mutex:
			self.heartbeat_message.requests += 1

		with self.request_mutex:
			if self.current_request is not None:
				self.get_logger().error("capture request was received while another request was being processed")
				self.heartbeat_message.errors += 1
				return
			self.current_request = request
			self.capture_semaphore.release()

	def __shutdown_callback(self, data: Control):
		self.get_logger().info("received shutdown request")
		self.exit_request = data
		self.capture_semaphore.release()

	def cleanup(self):
		self.get_logger().warn("no cleanup is defined for this node")
	
	def publish_sensor_data(self, content: "list[str]", metadata: dict, index: int):
		self.get_logger().warn("This method is deprecated. Return a tuple of (content, metadata) from capture() instead.")
		sd = SensorData()

		sd.content = content
		sd.metadata = json.dumps(metadata)
		sd.index = index
		sd.collected_at = int(datetime.now().timestamp() * 1000)

		self.data_publisher.publish(sd)
