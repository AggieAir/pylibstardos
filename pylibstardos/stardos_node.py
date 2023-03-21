from threading import Lock
import json
import sys
import os.path
import rclpy
from rclpy.node import Node

from stardos_interfaces.msg import NodeHeartbeat, Control

class StardosNode(Node):

	# measured in seconds
	heartbeat_cadence = 1
	heartbeat_topic = 'heartbeat'
	heartbeat_message = NodeHeartbeat()
	state_mutex = Lock()
	args: dict
	config: dict

	def __init__(self, name):
		super().__init__(name)

		try:
			self.args = json.load(sys.stdin)
			self.config = self.args["config"]
		except:
			self.get_logger().warn("no config given")

		namespace = self.get_namespace().split('/')
		self.ns_system = namespace[1]
		self.ns_computer = namespace[2]
		self.ns_group = namespace[3]
		try:
			self.ns_pipeline = namespace[4]
			self.ns_node = namespace[5]
		finally:
			pass

		self.get_logger().info(f'setting up publisher on {self.get_namespace()}/{self.heartbeat_topic}')
		self.heartbeat_pub = self.create_publisher(
			NodeHeartbeat,
			self.heartbeat_topic,
			100)

		self.shutdown_sub = self.create_subscription(
			Control,
			'/'.join(namespace[:3]),
			self.__shutdown_callback,
			10)


		self.heartbeat_timer = self.create_timer(self.heartbeat_cadence, self.heartbeat_callback)

	def heartbeat_callback(self):
		self.get_logger().debug(f'sending heartbeat message {self.heartbeat_message}')
		self.heartbeat_pub.publish(self.heartbeat_message)

	def __shutdown_callback(self, *args):
		if self.shutdown():
			try:
				self.destroy_node()
			finally:
				rclpy.shutdown()
				sys.exit(0)

	def shutdown() -> bool:
		"""
		Should return true when node is ready for shutdown
		"""
		self.get_logger().warn("Using default shutdown handler")
		return True
