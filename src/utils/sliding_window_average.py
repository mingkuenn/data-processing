class SlidingWindowAverage:
    def __init__(self, window_size: int):
        self.window_size = window_size
        self.values = []

    def add_value(self, value: float):
        self.values.append(value)
        if len(self.values) > self.window_size:
            self.values.pop(0)

    def get_average(self) -> float:
        if not self.values:
            return 0.0
        return sum(self.values) / len(self.values)
