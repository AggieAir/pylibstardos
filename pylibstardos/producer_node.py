from pylibstardos.stardos_node import StardosNode

import json
from datetime import datetime

import os
from os.path import dirname
from pathlib import Path

from stardos_interfaces.msg import Control
from stardos_interfaces.msg import SensorData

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
			self.capture,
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

	def capture(self, data: Control):
		self.get_logger().warn("capture needs to be overridden")

	def __shutdown_callback(self, data: Control):
		self.get_logger().info("shutting down")
		# Tell the next node in the chain to shut down. Use the same message.
		self.shutdown_publisher.publish(data)
		self.cleanup()
		self.destroy_node()
		rclpy.shutdown()

	def cleanup(self):
		self.get_logger().warn("no cleanup is defined for this node")
	
	def publish_sensor_data(self, content: "list[str]", metadata: dict, index: int):
		sd = SensorData()

		sd.content = content
		sd.metadata = json.dumps(metadata)
		sd.index = index
		sd.collected_at = int(datetime.now().timestamp() * 1000)

		self.data_publisher.publish(sd)
