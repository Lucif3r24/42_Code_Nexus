from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):
    data: list[str]
    total_ingested: int

    @abstractmethod
    def validate(self, data: Any) -> bool:
        ...

    @abstractmethod
    def ingest(self, data: Any) -> None:
        ...

    def output(self) -> tuple[int, str]:
        index = (self.total_ingested - len(self.data))
        oldest_data = self.data.pop(0)
        return index, oldest_data


class NumericProcessor(DataProcessor):
    def __init__(self) -> None:
        self.data: list[str] = []
        self.total_ingested: int = 0

    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            for elements in data:
                if not isinstance(elements, (int, float)):
                    return False
            return True
        return isinstance(data, (int, float))

    def ingest(self, data: int | float | list[int | float]) -> None:
        if not self.validate(data):
            raise ValueError("Improper numeric data")
        if isinstance(data, (int, float)):
            self.data += [str(data)]
            self.total_ingested += 1
        else:
            for elements in data:
                self.data += [str(elements)]
                self.total_ingested += 1


class TextProcessor(DataProcessor):
    def __init__(self) -> None:
        self.data: list[str] = []
        self.total_ingested: int = 0

    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            for elements in data:
                if not isinstance(elements, str):
                    return False
            return True
        return isinstance(data, str)

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise ValueError("Improper string data")
        if isinstance(data, str):
            self.data += [str(data)]
            self.total_ingested += 1
        else:
            for elements in data:
                self.data += [str(elements)]
                self.total_ingested += 1


class LogProcessor(DataProcessor):
    def __init__(self) -> None:
        self.data: list[str] = []
        self.total_ingested: int = 0

    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            for elements in data:
                if not isinstance(elements, dict):
                    return False
            return True
        return isinstance(data, dict)

    def ingest(self, data: dict | list[dict]) -> None:
        if not self.validate(data):
            raise ValueError("Improper key-value data")
        level = "log_level"
        message = "log_message"
        if isinstance(data, dict):
            joined_data = data[level] + ": " + data[message]
            self.data += [joined_data]
            self.total_ingested += 1
        else:
            for elements in data:
                joined_data = elements[level] + ": " + elements[message]
                self.data += [joined_data]
                self.total_ingested += 1


if __name__ == "__main__":
    print("=== Code Nexus - Data Processor ===\n")

    print("Testing Numeric Processor...")
    num_proc = NumericProcessor()
    print(f"Trying to validate input '42': {num_proc.validate(42)}")
    print(f"Trying to validate input 'Hello': {num_proc.validate('Hello')}")
    print("Test invalid ingestion of string 'foo' without prior validation: ")
    try:
        num_proc.ingest("foo")
    except ValueError as e:
        print(f"Got exception: {e}")
    print("Processing data: [1, 2, 3, 4, 5]")
    num_proc.ingest([1, 2, 3, 4, 5])
    print("Extracting 3 values...")
    num_value0 = num_proc.output()
    num_value1 = num_proc.output()
    num_value2 = num_proc.output()
    print(f"Numeric value {num_value0[0]}: {num_value0[1]}")
    print(f"Numeric value {num_value1[0]}: {num_value1[1]}")
    print(f"Numeric value {num_value2[0]}: {num_value2[1]}\n")

    print("Testing Text Processor...")
    text_proc = TextProcessor()
    print(f"Trying to validate input '42': {text_proc.validate(42)}")
    print("Processing data: ['Hello', 'Nexus', 'World']")
    text_proc.ingest(["Hello", "Nexus", "World"])
    print("Extracting 1 value...")
    text_value0 = text_proc.output()
    print(f"Text value {text_value0[0]}: {text_value0[1]}\n")

    print("Testing Log Processor...")
    log_proc = LogProcessor()
    print(f"Trying to validate input 'Hello': {log_proc.validate('Hello')}")
    print("Processing data: [{'log_level': 'NOTICE', 'log_message':"
          "'Connection to server'}, {'log_level': 'ERROR', 'log_message':"
          "'Unauthorized access!!'}]")
    log_proc.ingest([{'log_level': 'NOTICE', 'log_message': 'Connection to'
                      'server'}, {'log_level': 'ERROR', 'log_message':
                                  'Unauthorized access!!'}])
    print("Extracting 2 values...")
    log_value0 = log_proc.output()
    log_value1 = log_proc.output()
    print(f"Log entry {log_value1[0]}: {log_value1[1]}")
    print(f"Log entry {log_value0[0]}: {log_value0[1]}")
