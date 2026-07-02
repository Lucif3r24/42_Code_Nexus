from abc import ABC, abstractmethod
from typing import Any, Protocol


class DataProcessor(ABC):
    data: list[str]
    total_ingested: int
    name: str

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
        self.name = "Numeric Processor"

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
        self.name = "Text Processor"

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
        self.name = "Log Processor"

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


class ExportPlugin(Protocol):
    def process_output(self, data: list[tuple[int, str]]) -> None:
        ...


class CSVExport:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        values = [element[1] for element in data]
        result = ",".join(values)
        print(f"CSV Output: \n{result}")


class JSONExport:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        result: dict[str, str] = {}
        for element in data:
            result[f"item_{element[0]}"] = element[1]
        print(f"JSON Output: \n {result}")


class DataStream:
    def __init__(self) -> None:
        self.proc_list: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.proc_list += [proc]

    def process_stream(self, stream: list[Any]) -> None:
        for element in stream:
            valid = False
            for proc in self.proc_list:
                if proc.validate(element):
                    valid = True
                    proc.ingest(element)
                    break
            if not valid:
                print(
                    "DataStream error - Can't process element in "
                    f"stream: {element}")

    def print_processors_stats(self) -> None:
        if not self.proc_list:
            print("No processor found, no data")
        else:
            for proc in self.proc_list:
                print(
                    f"{proc.name}: total {proc.total_ingested} items processed"
                    f" ,remaining {len(proc.data)} on processor")

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        for proc in self.proc_list:
            result: list[tuple[int, str]] = []
            for _ in range(nb):
                if not proc.data:
                    break
                result += [proc.output()]
            plugin.process_output(result)


if __name__ == "__main__":
    print("=== Code Nexus - Data pipeline ===\n")

    print("Initialize Data Stream...\n")
    stream = DataStream()
    print("== DataStream statistics ==")
    stream.print_processors_stats()

    print("\nRegistering Processors\n")
    stream.register_processor(NumericProcessor())
    stream.register_processor(TextProcessor())
    stream.register_processor(LogProcessor())
    print("Send first batch of data on stream: ['Hello world', [3.14,-1, 2.71]"
          ", [{'log_level': 'WARNING', 'log_message': 'Telnet access! Use ssh "
          "instead'}, {'log_level': 'INFO', 'log_message': 'User wil is "
          "connected'}], 42, ['Hi', 'five']]\n")
    stream.process_stream(['Hello world', [3.14, -1, 2.71], [{
        'log_level': 'WARNING', 'log_message': 'Telnet access! Use ssh '
        'instead'}, {'log_level': 'INFO', 'log_message':
                     'User wil is connected'}], 42, ['Hi', 'five']])

    print("== DataStream statistics ==")
    stream.print_processors_stats()

    print("\nSend 3 processed data from each processor to a CSV plugin:")
    stream.output_pipeline(3, CSVExport())

    print("\n== DataStream statistics ==")
    stream.print_processors_stats()

    print("\nSend another batch of data: [21, ['I love AI', 'LLMs are "
          "wonderful', 'Stay healthy'], [{'log_level': 'ERROR', 'log_message'"
          ": '500 server crash'}, {'log_level': 'NOTICE', 'log_message': "
          "'Certificate expires in 10 days'}], [32, 42, 64, 84, 128, 168], "
          "'World hello']\n")
    stream.process_stream([
        21,
        ['I love AI', 'LLMs are wonderful', 'Stay healthy'],
        [{'log_level': 'ERROR', 'log_message': '500 server crash'},
         {'log_level': 'NOTICE',
          'log_message': 'Certificate expires in 10 days'}],
        [32, 42, 64, 84, 128, 168],
        'World hello'])

    print("\n== DataStream statistics ==")
    stream.print_processors_stats()

    print("\nSend 5 processed data from each processor to a JSON plugin:")
    stream.output_pipeline(5, JSONExport())

    print("\n== DataStream statistics ==")
    stream.print_processors_stats()
