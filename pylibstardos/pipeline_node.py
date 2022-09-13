from libstardos.stardos_node import StardosNode

import os

from stardos_interfaces.msg import SensorData

def extract_pipeline_config(config_in: dict):
	if "input" not in config_in:
		return None
	if "config" not in config_in:
		return None

	return config_in["input"], config_in["config"]


class PipelineNode(StardosNode):
	def __init__(self, name, input_topic, data_out_path=None):
		super().__init__(name)
		if data_out_path == None:
			self.data_out_path = "/opt/stardos/tmp" + self.get_namespace()
		else:
			self.data_out_path = data_out_path

		os.makedirs(self.data_out_path, exist_ok=True)

		self.data_subscription = self.create_subscription(
			SensorData,
			input_topic,
			self.sensor_data_received_callback,
			100)

		self.data_publisher = self.create_publisher(
			SensorData,
			"data",
			100)
	
	def sensor_data_received_callback(self, data: SensorData):
		self.get_logger().warn("sensor_data_received_callback needs to be overridden")
