from abc import ABC, abstractmethod
from typing import Any, Tuple, List


class DataProcessor(ABC):
    def __init__(self) -> None:
        self.storage: List[str] = []
        self.rank: int = 0

    def output(self) -> Tuple[int, str]:
        value = self.storage.pop(0)
        rank = self.rank
        self.rank += 1
        return (rank, value)

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, (int, float)):
            return True
        if isinstance(data, list):
            return all(isinstance(x, (int, float)) for x in data)
        return False

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Improper numeric data")
        if isinstance(data, list):
            for x in data:
                self.storage.append(str(x))
        else:
            self.storage.append(str(data))


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            return True
        if isinstance(data, list):
            return all(isinstance(x, str) for x in data)
        return False

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Improper text data")
        if isinstance(data, list):
            for x in data:
                self.storage.append(x)
        else:
            self.storage.append(str(data))


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, dict):
            return True
        if isinstance(data, list):
            return all(
                isinstance(x, dict) and
                all(isinstance(k, str) and isinstance(v, str)
                    for k, v in x.items())
                for x in data
            )
        return False

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Improper log data")
        if isinstance(data, list):
            for x in data:
                self.storage.append(
                    f"{x['log_level']}: {x['log_message']}"
                )
        else:
            self.storage.append(
                f"{data['log_level']}: {data['log_message']}"
            )


class DataStream:
    def __init__(self) -> None:
        self.processors: List[DataProcessor] = []
        self.total_processed: dict = {}

    def register_processor(self, proc: DataProcessor) -> None:
        self.processors.append(proc)
        self.total_processed[type(proc)] = 0

    def process_stream(self, stream: List[Any]) -> None:
        for element in stream:
            handled = False
            for proc in self.processors:
                if proc.validate(element):
                    proc.ingest(element)
                    count = len(element) if isinstance(element, list) else 1
                    self.total_processed[type(proc)] += count
                    handled = True
                    break
            if not handled:
                print(f"DataStream error - Can't process element in stream: {element}")

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if not self.processors:
            print("No processor found, no data")
            return
        for proc in self.processors:
            total = self.total_processed[type(proc)]
            remaining = len(proc.storage)
            print(f"{type(proc).__name__}: total {total} items processed, remaining {remaining} on processor")


def main() -> None:
    print("=== Code Nexus - Data Stream ===\n")

    print("Initialize Data Stream...")
    stream = DataStream()
    stream.print_processors_stats()

    print("\nRegistering Numeric Processor\n")
    numeric = NumericProcessor()
    stream.register_processor(numeric)

    batch = [
        'Hello world',
        [3.14, -1, 2.71],
        [
            {'log_level': 'WARNING', 'log_message': 'Telnet access! Use ssh instead'},
            {'log_level': 'INFO', 'log_message': 'User wil is connected'}
        ],
        42,
        ['Hi', 'five']
    ]
    print(f"Send first batch of data on stream: {batch}")
    stream.process_stream(batch)
    stream.print_processors_stats()

    print("\nRegistering other data processors")
    text = TextProcessor()
    log = LogProcessor()
    stream.register_processor(text)
    stream.register_processor(log)

    print("Send the same batch again")
    stream.process_stream(batch)
    stream.print_processors_stats()

    print("\nConsume some elements from the data processors: Numeric 3, Text 2, Log 1")
    for _ in range(3):
        numeric.output()
    for _ in range(2):
        text.output()
    log.output()

    stream.print_processors_stats()


if __name__ == "__main__":
    main()