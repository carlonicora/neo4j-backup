package com.phlow.neo4j.backup;

/** Position of the last closed transaction: the live transaction log is archived up to here. */
record LogBound(long version, long offset, long transactionId) {}
