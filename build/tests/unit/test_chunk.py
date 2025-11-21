import json
from typing import Iterator


def chunk_requests(
    header: str,
    streamer: Iterator[dict],
    min_chunk_size: int = 3e3
) -> Iterator[str]:
    actions, total_len = [], 0
    header_len = len(header)

    for document in streamer:
        serialized_document = json.dumps(document)
        actions.append(header)
        actions.append(serialized_document)

        total_len += header_len + len(serialized_document) + 2
        if total_len > min_chunk_size:
            result = "\n".join(actions)
            actions, total_len = [], 0
            yield result

    yield "\n".join(actions)


if __name__ == "__main__":
    header = '{"index": "_index": "somethinglong123"}'
    min_chunk_size = 500
    documents = [
        {"name": "File", "file_id": i}
        for i in range(1000)
    ]

    chunks = chunk_requests(header, documents, min_chunk_size)
    for chunk in chunks:
        print("New request: ============================")
        print(chunk)
