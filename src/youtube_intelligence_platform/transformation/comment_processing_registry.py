"""
Durable Silver Processing Registry.

Purpose:
    Register Kafka Bronze-batch notifications in PostgreSQL
    before processing them with Spark and Apache Iceberg.

Current functionality:
    - Validate required event metadata.
    - Insert a new processing record with PENDING status.
    - Verify metadata when the batch already exists.
    - Reject conflicting registrations.

Transaction management:
    The caller supplies a PostgreSQL connection and controls
    commit or rollback. This allows the registry operation to
    participate in a larger database transaction.

This module does not start Spark, write Iceberg data,
or commit Kafka consumer offsets.
"""

import re
import uuid

from psycopg import Connection
from psycopg.types.json import Jsonb


STORAGE_KEY_PATTERN = re.compile(
    r"^(?:videos/initial|comments/initial)/"
    r"channel_id=([A-Za-z0-9_-]+)/"
    r"(?:video_id=([A-Za-z0-9_-]+)/)?"
    r"batch_([a-f0-9]{64})\.json$"
)

CHECKSUM_PATTERN = re.compile(r"^[a-f0-9]{64}$")


def register_batch(
    conn: Connection,
    event: dict,
    topic: str,
    partition: int,
    offset: int,
) -> dict:
    """
    Register one Kafka event in the Silver processing registry.

    Returns:
        The registered row as a dictionary.

    Raises:
        ValueError when event metadata is inconsistent.

    The operation is idempotent for an identical event.
    """

    # STEP 1: Extract the required event fields.
    event_id = str(uuid.UUID(event["event_id"]))
    batch_id = event["batch_id"]
    channel_id = event["channel_id"]
    storage_key = event["storage_key"]
    checksum = event["checksum_sha256"]

    # STEP 2: Validate the logical HDFS batch reference.
    match = STORAGE_KEY_PATTERN.fullmatch(storage_key)

    if match is None:
        raise ValueError("Invalid Bronze storage key")

    path_channel_id, path_video_id, path_batch_id = match.groups()

    # Preserve the existing video contract, while allowing comments
    # to carry an additional video_id partition in their HDFS key.
    is_comment = storage_key.startswith("comments/initial/")
    if is_comment and (
        path_video_id is None or event.get("video_id") != path_video_id
    ):
        raise ValueError("Comment video ID does not match storage key")
    if not is_comment and path_video_id is not None:
        raise ValueError("Unexpected video ID partition in video key")

    if batch_id != path_batch_id:
        raise ValueError("Batch ID does not match storage key")

    if channel_id != path_channel_id:
        raise ValueError("Channel ID does not match storage key")

    if (
        not isinstance(checksum, str)
        or CHECKSUM_PATTERN.fullmatch(checksum) is None
    ):
        raise ValueError("Invalid SHA-256 checksum")

    if (
        not isinstance(topic, str)
        or not topic
        or type(partition) is not int
        or partition < 0
        or type(offset) is not int
        or offset < 0
    ):
        raise ValueError("Invalid Kafka coordinates")

    # STEP 3: Insert new work without overwriting an
    # existing batch or resetting its processing state.
    conn.execute(
        """
        INSERT INTO ingestion.silver_batch_processing (
            batch_id,
            event_id,
            channel_id,
            storage_key,
            checksum_sha256,
            topic,
            kafka_partition,
            kafka_offset
        )
        VALUES (
            %(batch_id)s,
            %(event_id)s,
            %(channel_id)s,
            %(storage_key)s,
            %(checksum)s,
            %(topic)s,
            %(partition)s,
            %(offset)s
        )
        ON CONFLICT (batch_id) DO NOTHING
        """,
        {
            "batch_id": batch_id,
            "event_id": event_id,
            "channel_id": channel_id,
            "storage_key": storage_key,
            "checksum": checksum,
            "topic": topic,
            "partition": partition,
            "offset": offset,
        },
    )

    # STEP 4: Lock and retrieve the authoritative row.
    # The lock prevents another transaction from changing
    # the row while we verify its identity.
    row = conn.execute(
        """
        SELECT
            batch_id,
            event_id,
            channel_id,
            storage_key,
            checksum_sha256,
            topic,
            kafka_partition,
            kafka_offset,
            status,
            attempt_count
        FROM ingestion.silver_batch_processing
        WHERE batch_id = %s
        FOR UPDATE
        """,
        (batch_id,),
    ).fetchone()

    if row is None:
        raise RuntimeError("Registered batch could not be found")

    columns = [
        "batch_id",
        "event_id",
        "channel_id",
        "storage_key",
        "checksum_sha256",
        "topic",
        "kafka_partition",
        "kafka_offset",
        "status",
        "attempt_count",
    ]

    registered = dict(zip(columns, row))

    # STEP 5: Detect event identity or metadata conflicts.
    # Replaying the identical Kafka event is permitted.
    expected = {
        "batch_id": batch_id,
        "event_id": uuid.UUID(event_id),
        "channel_id": channel_id,
        "storage_key": storage_key,
        "checksum_sha256": checksum,
        "topic": topic,
        "kafka_partition": partition,
        "kafka_offset": offset,
    }

    for field, value in expected.items():
        if registered[field] != value:
            raise ValueError(
                f"Conflicting registration metadata: {field}"
            )

    # STEP 6: Return the existing or newly created state.
    # The caller decides whether to commit the transaction.
    return registered


"""
Atomic processing claims for the Silver registry.

Purpose:
    Allow exactly one worker to acquire a PostgreSQL
    processing lease for a given Bronze batch.

Behavior:
    - PENDING and FAILED batches can be claimed.
    - Expired PROCESSING claims can be recovered.
    - Active PROCESSING claims cannot be stolen.
    - COMPLETED batches cannot be claimed.
    - Every successful claim gets a new UUID token.

Transaction:
    The caller must commit the claim before starting Spark.
    Never hold this database transaction open during a job.
"""

from datetime import timedelta
from uuid import uuid4


def claim_batch(
    conn,
    batch_id: str,
    lease_seconds: int = 1200,
) -> dict | None:
    """
    Atomically acquire a processing lease.

    Args:
        conn: Open psycopg PostgreSQL connection.
        batch_id: Registered logical Bronze batch ID.
        lease_seconds: Duration before the claim expires.

    Returns:
        A dictionary with claim metadata if successful,
        or None if the batch cannot currently be claimed.

    Important:
        A successful return is not durable until the caller
        commits the PostgreSQL transaction.
    """

    # STEP 1: Validate lease duration before accessing the DB.
    if type(lease_seconds) is not int or lease_seconds <= 0:
        raise ValueError("lease_seconds must be positive")

    if not isinstance(batch_id, str) or not batch_id:
        raise ValueError("batch_id is required")

    # STEP 2: Generate a unique ownership token.
    # An expired worker must not reuse its old token.
    token = uuid4()

    # STEP 3: Atomically find and claim an eligible row.
    #
    # FOR UPDATE SKIP LOCKED:
    #   - Locks the candidate batch row.
    #   - Competing workers skip a row already locked.
    #
    # We accept:
    #   - PENDING
    #   - FAILED
    #   - PROCESSING with an expired lease
    #
    # COMPLETED records are never selected.
    result = conn.execute(
        """
        WITH candidate AS (
            SELECT batch_id
            FROM ingestion.silver_batch_processing
            WHERE batch_id = %(batch_id)s
              AND (
                  status IN ('PENDING', 'FAILED')
                  OR (
                      status = 'PROCESSING'
                      AND lease_expires_at <= NOW()
                  )
              )
            FOR UPDATE SKIP LOCKED
        )
        UPDATE ingestion.silver_batch_processing AS registry
        SET
            status = 'PROCESSING',
            claim_token = %(token)s,
            claimed_at = NOW(),
            lease_expires_at =
                NOW() + (%(lease_seconds)s * INTERVAL '1 second'),
            attempt_count = attempt_count + 1,
            last_error = NULL,
            updated_at = NOW()
        FROM candidate
        WHERE registry.batch_id = candidate.batch_id
        RETURNING
            registry.batch_id,
            registry.status,
            registry.claim_token,
            registry.attempt_count,
            registry.claimed_at,
            registry.lease_expires_at
        """,
        {
            "batch_id": batch_id,
            "token": token,
            "lease_seconds": lease_seconds,
        },
    ).fetchone()

    # STEP 4: An unavailable claim returns None.
    # This also covers an unknown or completed batch.
    if result is None:
        return None

    # STEP 5: Return ownership information to the caller.
    columns = (
        "batch_id",
        "status",
        "claim_token",
        "attempt_count",
        "claimed_at",
        "lease_expires_at",
    )

    return dict(zip(columns, result))


"""
Ownership-safe processing transitions.

Purpose:
    Update PostgreSQL processing status only when
    the caller still owns the active batch claim.

Functions:
    - mark_completed(): PROCESSING -> COMPLETED
    - mark_failed(): PROCESSING -> FAILED

Safety:
    - Reject stale or incorrect claim tokens.
    - Reject expired processing leases.
    - Do not modify already completed batches.
    - Caller controls transaction commit/rollback.
"""

from uuid import UUID


def _validate_claim_identity(batch_id, claim_token):
    """
    Validate the identifiers used in a state transition.

    The claim token must be a valid UUID.
    """
    if not isinstance(batch_id, str) or not batch_id:
        raise ValueError("batch_id is required")

    try:
        token = UUID(str(claim_token))
    except (ValueError, TypeError, AttributeError):
        raise ValueError("Invalid claim_token") from None

    return token


def mark_completed(
    conn,
    batch_id: str,
    claim_token,
) -> bool:
    """
    Mark a batch COMPLETED if the caller owns its lease.

    Returns:
        True if the transition succeeds.
        False if the claim is stale, expired,
        missing, or already completed.

    Important:
        Call only after the Iceberg job has succeeded.
        The caller must commit this PostgreSQL transaction.
    """

    token = _validate_claim_identity(batch_id, claim_token)

    # STEP 1: Atomically update only the active owner.
    #
    # statement_timestamp() uses the start time of this SQL
    # statement, rather than the start of a possibly older
    # database transaction.
    #
    # The WHERE conditions serve as a conditional state
    # transition (compare-and-set).
    result = conn.execute(
        """
        UPDATE ingestion.silver_batch_processing
        SET
            status = 'COMPLETED',
            completed_at = statement_timestamp(),
            updated_at = statement_timestamp(),
            claim_token = NULL,
            claimed_at = NULL,
            lease_expires_at = NULL,
            last_error = NULL
        WHERE batch_id = %(batch_id)s
          AND status = 'PROCESSING'
          AND claim_token = %(token)s
          AND lease_expires_at > statement_timestamp()
        RETURNING batch_id
        """,
        {
            "batch_id": batch_id,
            "token": token,
        },
    ).fetchone()

    # STEP 2: Return whether exactly one batch was updated.
    # False means the caller must not assume completion
    # has been durably recorded.
    return result is not None


def mark_failed(
    conn,
    batch_id: str,
    claim_token,
    error_message: str,
) -> bool:
    """
    Record a processing failure for the active lease owner.

    Returns:
        True if the failure was recorded.
        False if ownership is no longer valid.

    Behavior:
        - Changes PROCESSING -> FAILED.
        - Preserves attempt_count.
        - Saves a bounded diagnostic message.
        - Releases the claim so the batch can be retried.

    Note:
        The caller must commit the transaction.
    """

    token = _validate_claim_identity(batch_id, claim_token)

    if not isinstance(error_message, str):
        raise ValueError("error_message must be a string")

    # STEP 1: Bound the stored error length so an unusually
    # large exception does not fill our audit table.
    safe_error = error_message[:2000] or "Unknown error"

    # STEP 2: Change state only if the worker still holds
    # an active and unexpired processing lease.
    result = conn.execute(
        """
        UPDATE ingestion.silver_batch_processing
        SET
            status = 'FAILED',
            last_error = %(error)s,
            updated_at = statement_timestamp(),
            claim_token = NULL,
            claimed_at = NULL,
            lease_expires_at = NULL
        WHERE batch_id = %(batch_id)s
          AND status = 'PROCESSING'
          AND claim_token = %(token)s
          AND lease_expires_at > statement_timestamp()
        RETURNING batch_id
        """,
        {
            "batch_id": batch_id,
            "token": token,
            "error": safe_error,
        },
    ).fetchone()

    # STEP 3: Inform the caller whether its state
    # transition was accepted.
    return result is not None


def renew_claim(
    conn,
    batch_id: str,
    claim_token,
    lease_seconds: int = 1200,
) -> dict | None:
    """
    Renew the processing lease for its current owner.

    Purpose:
        Keep a long-running Spark processing job's
        PostgreSQL claim active.

    Conditions:
        - The batch must be PROCESSING.
        - The claim token must match.
        - The existing lease must not have expired.
        - A completed or failed batch cannot be renewed.

    Returns:
        A dictionary containing the renewed lease expiry,
        or None if the renewal was rejected.

    Transaction:
        The caller must commit the renewal to make
        it visible to other PostgreSQL connections.

    Safety:
        Does not change attempt_count.
        Does not generate a new claim token.
        Does not modify Kafka or Iceberg.
    """

    # STEP 1: Validate the batch and ownership token.
    # Reuse the existing helper from this module.
    token = _validate_claim_identity(
        batch_id,
        claim_token,
    )

    # STEP 2: Reject invalid lease durations.
    if type(lease_seconds) is not int or lease_seconds <= 0:
        raise ValueError(
            "lease_seconds must be a positive integer"
        )

    # STEP 3: Extend the lease with one atomic UPDATE.
    #
    # statement_timestamp() is used as the reference clock.
    # The old lease must still be valid at renewal time.
    #
    # The new expiry is measured from the later of:
    # - the current lease expiration
    # - the current statement timestamp
    #
    # This ensures a successful renewal never shortens
    # the remaining lease.
    row = conn.execute(
        """
        UPDATE ingestion.silver_batch_processing
        SET
            lease_expires_at = GREATEST(
                lease_expires_at,
                statement_timestamp()
                    + (%(lease_seconds)s * INTERVAL '1 second')
            ),
            updated_at = statement_timestamp()
        WHERE batch_id = %(batch_id)s
          AND status = 'PROCESSING'
          AND claim_token = %(token)s
          AND lease_expires_at > statement_timestamp()
        RETURNING
            batch_id,
            claim_token,
            attempt_count,
            lease_expires_at
        """,
        {
            "batch_id": batch_id,
            "token": token,
            "lease_seconds": lease_seconds,
        },
    ).fetchone()

    # STEP 4: No row means the worker no longer
    # holds a valid active claim.
    if row is None:
        return None

    # STEP 5: Return the updated claim metadata.
    return {
        "batch_id": row[0],
        "claim_token": row[1],
        "attempt_count": row[2],
        "lease_expires_at": row[3],
    }