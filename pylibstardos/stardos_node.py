from threading import Lock
import json
import sys

import rclpy
from rclpy.node import Node 

from stardos_interfaces.msg import NodeHeartbeat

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

		self.get_logger().info(f'setting up publisher on {self.get_namespace()}/{self.heartbeat_topic}')
		self.heartbeat_pub = self.create_publisher(
			NodeHeartbeat,
			self.heartbeat_topic,
			100)

		self.heartbeat_timer = self.create_timer(self.heartbeat_cadence, self.heartbeat_callback)

	def heartbeat_callback(self):
		self.get_logger().debug(f'sending heartbeat message')
		with self.state_mutex:
			self.heartbeat_pub.publish(self.heartbeat_message)
