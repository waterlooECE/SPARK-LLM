"""Shared membership checks for both placement policies and saved assignments."""


def validate_documents(documents, partition_count):
    if type(partition_count) is not int or partition_count < 1:
        raise ValueError("Partition count must be a positive integer")

    ids = [document.document_id for document in documents]

    if any(not isinstance(i, str) or not i for i in ids) or len(set(ids)) != len(ids):
        raise ValueError("Documents must have distinct nonempty IDs")


def validate_assignments(documents, assignments, *, partition_count):
    validate_documents(documents, partition_count)
    expected = {document.document_id: document.token_count for document in documents}
    actual = [assignment.document_id for assignment in assignments]

    if len(actual) != len(expected) or set(actual) != set(expected):
        raise ValueError("Missing, duplicate or unexpected document assignments")

    for assignment in assignments:
        if (
            type(assignment.partition_id) is not int
            or not 0 <= assignment.partition_id < partition_count
        ):
            raise ValueError("Assignment partition is outside the configured range")

        if (
            type(assignment.source_token_count) is not int
            or assignment.source_token_count != expected[assignment.document_id]
        ):
            raise ValueError("Assignment token count differs from the source")
