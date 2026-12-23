-- Validators registered on L1 that the node set does not list yet: their registration did not
-- verify, or names no staking key. Later events apply to them, and a key update can list them.
-- Holds the whole set as of the finalized L1 block.
CREATE TABLE unlisted_validator (
    address TEXT PRIMARY KEY,
    -- Basis points
    commission INTEGER NOT NULL,
    -- Store as string to preserve precision for U256
    stake TEXT NOT NULL,
    -- Empty if the validator has none
    metadata_uri TEXT NOT NULL,
    -- A validator that is not authenticated: the BLS key it registered, if it parses
    bls_key TEXT,
    -- An authenticated validator without a staking key: its Schnorr key
    state_key TEXT,
    CHECK (bls_key IS NULL OR state_key IS NULL)
);
