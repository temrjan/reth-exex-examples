//! Example of an ExEx that listens to ETH bridging events from OP Stack chains and stores deposits
//! and withdrawals in a SQLite database in the node's data directory. After a restart, it continues
//! after the last L1 block that it processed.

use alloy_eips::BlockNumHash;
use alloy_primitives::{address, Address, B256};
use alloy_sol_types::{sol, SolEventInterface};
use futures::{Future, FutureExt, TryStreamExt};
use reth::api::{BlockBody, NodeTypes};
use reth_ethereum_primitives::{Block, EthPrimitives, TransactionSigned};
use reth_execution_types::Chain;
use reth_exex::{ExExContext, ExExEvent, ExExHead};
use reth_node_api::FullNodeComponents;
use reth_node_ethereum::EthereumNode;
use reth_primitives_traits::{Log, RecoveredBlock};
use reth_provider::{BlockHashReader, ProviderError, StageCheckpointReader};
use reth_stages_types::StageId;
use reth_tracing::tracing::info;
use rusqlite::{Connection, TransactionBehavior};
use std::str::FromStr;

sol!(L1StandardBridge, "l1_standard_bridge_abi.json");
use crate::L1StandardBridge::{ETHBridgeFinalized, ETHBridgeInitiated, L1StandardBridgeEvents};

const DATABASE_PATH: &str = "op_bridge.db";

const OP_BRIDGES: [Address; 6] = [
    address!("3154Cf16ccdb4C6d922629664174b904d80F2C35"),
    address!("3a05E5d33d7Ab3864D53aaEc93c8301C1Fa49115"),
    address!("697402166Fbf2F22E970df8a6486Ef171dbfc524"),
    address!("99C9fc46f92E8a1c0deC1b1747d010903E884bE1"),
    address!("735aDBbE72226BD52e818E7181953f42E3b0FF21"),
    address!("3B95bC951EE0f553ba487327278cAc44f29715E5"),
];

/// Initializes the ExEx.
///
/// Configures the SQLite database, creates the tables if they don't exist, and subscribes to the
/// notifications stream from the last processed L1 block.
async fn init<Node>(
    mut ctx: ExExContext<Node>,
    mut connection: Connection,
) -> eyre::Result<impl Future<Output = eyre::Result<()>>>
where
    Node: FullNodeComponents<Types: NodeTypes<Primitives = EthPrimitives>>,
{
    // Every L1 block writes to the database. In this mode, writes don't wait for readers.
    connection.pragma_update(None, "journal_mode", "WAL")?;
    create_tables(&mut connection)?;

    let l1_head = match get_l1_head(&connection)? {
        Some(l1_head) => l1_head,
        None => {
            // Start after the last L1 block that the node has executed. During a pipeline sync, it
            // is ahead of `ctx.head`. Store it, because the node can be killed before the ExEx has
            // processed the next L1 blocks.
            let checkpoint = ctx.provider().get_stage_checkpoint(StageId::Execution)?;
            let number = checkpoint.unwrap_or_default().block_number;
            let hash = ctx
                .provider()
                .block_hash(number)?
                .ok_or(ProviderError::HeaderNotFound(number.into()))?;
            let l1_head = BlockNumHash::new(number, hash);
            set_l1_head(&connection, l1_head)?;
            l1_head
        }
    };
    // If the node was killed before it persisted this L1 block, the stream first reverts it.
    ctx.set_notifications_with_head(ExExHead::new(l1_head));

    Ok(op_bridge_exex(ctx, connection))
}

/// Create SQLite tables if they do not exist.
fn create_tables(connection: &mut Connection) -> rusqlite::Result<()> {
    // Create deposits and withdrawals tables
    create_events_table(connection, "deposits")?;
    create_events_table(connection, "withdrawals")?;

    // Create a bridge contract addresses table and insert known ones with their respective
    // names
    connection.execute(
        r#"
            CREATE TABLE IF NOT EXISTS contracts (
                id              INTEGER PRIMARY KEY,
                address         TEXT NOT NULL UNIQUE,
                name            TEXT NOT NULL
            );
            "#,
        (),
    )?;
    connection.execute(
        r#"
            INSERT OR IGNORE INTO contracts (address, name)
            VALUES
                ('0x3154Cf16ccdb4C6d922629664174b904d80F2C35', 'Base'),
                ('0x3a05E5d33d7Ab3864D53aaEc93c8301C1Fa49115', 'Blast'),
                ('0x697402166Fbf2F22E970df8a6486Ef171dbfc524', 'Blast'),
                ('0x99C9fc46f92E8a1c0deC1b1747d010903E884bE1', 'Optimism'),
                ('0x735aDBbE72226BD52e818E7181953f42E3b0FF21', 'Mode'),
                ('0x3B95bC951EE0f553ba487327278cAc44f29715E5', 'Manta');
            "#,
        (),
    )?;

    // Single-row table recording the last L1 block processed by the ExEx.
    connection.execute(
        r#"
            CREATE TABLE IF NOT EXISTS l1_head (
                id     INTEGER PRIMARY KEY CHECK (id = 0),
                number INTEGER NOT NULL,
                hash   TEXT NOT NULL
            );
            "#,
        (),
    )?;

    info!("Initialized database tables");

    Ok(())
}

/// Get the L1 block after which the ExEx continues.
fn get_l1_head(connection: &Connection) -> eyre::Result<Option<BlockNumHash>> {
    let l1_head = connection.query_row::<(u64, String), _, _>(
        "SELECT number, hash FROM l1_head",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    );
    match l1_head {
        Ok((number, hash)) => Ok(Some(BlockNumHash::new(number, B256::from_str(&hash)?))),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Set the L1 block after which the ExEx continues.
fn set_l1_head(connection: &Connection, l1_head: BlockNumHash) -> rusqlite::Result<()> {
    connection.execute(
        "INSERT INTO l1_head (id, number, hash) VALUES (0, ?, ?) ON CONFLICT(id) DO UPDATE SET number = excluded.number, hash = excluded.hash",
        (l1_head.number, l1_head.hash.to_string()),
    )?;
    Ok(())
}

/// Create a SQLite table for bridge events if it does not exist.
///
/// A transaction can emit several events, so the log index is part of the key. Tables of earlier
/// versions have no log index and allow only one event per transaction. SQLite can't change the
/// constraints of a table, so such a table is created again with the same rows. Their log index
/// stays `NULL`, because it was not stored.
fn create_events_table(connection: &mut Connection, table: &str) -> rusqlite::Result<()> {
    let db_tx = connection.transaction()?;

    let is_old_table = db_tx.query_row(
        "SELECT COUNT(*) > 0 AND SUM(name = 'log_index') = 0 FROM pragma_table_info(?)",
        (table,),
        |row| row.get::<_, bool>(0),
    )?;
    if is_old_table {
        db_tx.execute_batch(&format!(
            r#"
            CREATE TEMP TABLE old_{table} AS SELECT * FROM {table};
            DROP TABLE {table};
            "#
        ))?;
    }

    db_tx.execute_batch(&format!(
        r#"
            CREATE TABLE IF NOT EXISTS {table} (
                id               INTEGER PRIMARY KEY,
                block_number     INTEGER NOT NULL,
                tx_hash          TEXT NOT NULL,
                contract_address TEXT NOT NULL,
                "from"           TEXT NOT NULL,
                "to"             TEXT NOT NULL,
                amount           TEXT NOT NULL,
                log_index        INTEGER,
                UNIQUE (tx_hash, log_index)
            );
            CREATE INDEX IF NOT EXISTS {table}_block_number ON {table} (block_number);
            "#
    ))?;

    if is_old_table {
        db_tx.execute_batch(&format!(
            r#"
            INSERT INTO {table} (id, block_number, tx_hash, contract_address, "from", "to", amount)
            SELECT id, block_number, tx_hash, contract_address, "from", "to", amount
            FROM temp.old_{table};
            DROP TABLE temp.old_{table};
            "#
        ))?;
        info!(table, "Added the log index to the database table");
    }

    db_tx.commit()
}

/// An example of ExEx that listens to ETH bridging events from OP Stack chains
/// and stores deposits and withdrawals in a SQLite database.
async fn op_bridge_exex<Node>(
    mut ctx: ExExContext<Node>,
    mut connection: Connection,
) -> eyre::Result<()>
where
    Node: FullNodeComponents<Types: NodeTypes<Primitives = EthPrimitives>>,
{
    // Process all new chain state notifications
    while let Some(notification) = ctx.notifications.try_next().await? {
        // A kill must not separate the changes of a notification from its last L1 block. Take the
        // write lock at the start: a transaction that starts with a read fails at its first write
        // if another connection is writing, instead of waiting for it.
        let db_tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

        if let Some(reverted_chain) = notification.reverted_chain() {
            revert(&db_tx, &reverted_chain, notification.committed_chain().as_deref())?;
        }

        if let Some(committed_chain) = notification.committed_chain() {
            commit(&db_tx, &committed_chain)?;
        }

        db_tx.commit()?;

        if let Some(committed_chain) = notification.committed_chain() {
            // Send a finished height event, signaling the node that we don't need any blocks below
            // this height anymore
            ctx.events.send(ExExEvent::FinishedHeight(committed_chain.tip().num_hash()))?;
        }
    }

    Ok(())
}

/// Process a chain revert inside an open database transaction.
///
/// In a reorg, `new_chain` replaces the reverted `chain`.
fn revert(db_tx: &Connection, chain: &Chain, new_chain: Option<&Chain>) -> eyre::Result<()> {
    let l1_head = get_l1_head(db_tx)?.ok_or_else(|| eyre::eyre!("last L1 block not found"))?;
    // If L1 reorgs while the ExEx catches up, it can already be on the new chain when it gets the
    // reorg.
    if new_chain.is_some_and(|new_chain| new_chain.block_number(l1_head.hash).is_some()) {
        return Ok(());
    }
    // If the node lost an L1 reorg, reth commits the replaced blocks again and then reverts the
    // blocks below them.
    eyre::ensure!(
        chain.block_number(l1_head.hash).is_some(),
        "reverted L1 blocks {:?} don't contain the last processed L1 block {l1_head:?}, restart the node to continue from it",
        chain.range()
    );

    // If the node got lost L1 blocks again in one notification and was killed before the ExEx
    // stored it, reth reverts them all. Skip the L1 blocks that are not processed.
    let events =
        decode_chain_into_events(chain).filter(|(block, ..)| block.number <= l1_head.number);

    let mut deposits = 0;
    let mut withdrawals = 0;

    for (_, tx, _, _, event) in events {
        match event {
            // L1 -> L2 deposit
            L1StandardBridgeEvents::ETHBridgeInitiated(ETHBridgeInitiated { .. }) => {
                let deleted = db_tx
                    .execute("DELETE FROM deposits WHERE tx_hash = ?;", (tx.hash().to_string(),))?;
                deposits += deleted;
            }
            // L2 -> L1 withdrawal
            L1StandardBridgeEvents::ETHBridgeFinalized(ETHBridgeFinalized { .. }) => {
                let deleted = db_tx.execute(
                    "DELETE FROM withdrawals WHERE tx_hash = ?;",
                    (tx.hash().to_string(),),
                )?;
                withdrawals += deleted;
            }
            _ => continue,
        }
    }

    set_l1_head(db_tx, chain.fork_block())?;
    info!(block_range = ?chain.range(), %deposits, %withdrawals, "Reverted chain events");

    Ok(())
}

/// Process a chain commit inside an open database transaction.
fn commit(db_tx: &Connection, chain: &Chain) -> eyre::Result<()> {
    let l1_head = get_l1_head(db_tx)?.ok_or_else(|| eyre::eyre!("last L1 block not found"))?;
    // If L1 reorgs while reth reads the blocks that the ExEx missed, the chain can contain blocks
    // of both branches.
    let connected = chain
        .blocks_iter()
        .zip(chain.blocks_iter().skip(1))
        .all(|(parent, block)| block.parent_hash == parent.hash());
    eyre::ensure!(
        connected && (chain.fork_block() == l1_head || chain.block_number(l1_head.hash).is_some()),
        "committed L1 blocks {:?} don't follow the last processed L1 block {l1_head:?}, restart the node to continue from it",
        chain.range()
    );

    // An older database without `l1_head` can already contain events of blocks that the node lost
    // before the upgrade. Replace any stored events at or above the first unprocessed block.
    let range = chain.range();
    let first_new_block = (*range.start()).max(l1_head.number.saturating_add(1));
    for table in ["deposits", "withdrawals"] {
        db_tx.execute(
            &format!("DELETE FROM {table} WHERE block_number >= ?;"),
            (first_new_block,),
        )?;
    }

    // A node that falls behind syncs from the last L1 block that it persisted, so it commits the
    // later ones again without a revert. Skip the L1 blocks that are already processed.
    let events =
        decode_chain_into_events(chain).filter(|(block, ..)| block.number > l1_head.number);

    let mut deposits = 0;
    let mut withdrawals = 0;

    for (block, tx, log_index, log, event) in events {
        match event {
            // L1 -> L2 deposit
            L1StandardBridgeEvents::ETHBridgeInitiated(ETHBridgeInitiated {
                amount,
                from,
                to,
                ..
            }) => {
                let inserted = db_tx.execute(
                    r#"
                    INSERT INTO deposits (block_number, tx_hash, contract_address, "from", "to", amount, log_index)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    "#,
                    (
                        block.number,
                        tx.hash().to_string(),
                        log.address.to_string(),
                        from.to_string(),
                        to.to_string(),
                        amount.to_string(),
                        log_index,
                    ),
                )?;
                deposits += inserted;
            }
            // L2 -> L1 withdrawal
            L1StandardBridgeEvents::ETHBridgeFinalized(ETHBridgeFinalized {
                amount,
                from,
                to,
                ..
            }) => {
                let inserted = db_tx.execute(
                    r#"
                    INSERT INTO withdrawals (block_number, tx_hash, contract_address, "from", "to", amount, log_index)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    "#,
                    (
                        block.number,
                        tx.hash().to_string(),
                        log.address.to_string(),
                        from.to_string(),
                        to.to_string(),
                        amount.to_string(),
                        log_index,
                    ),
                )?;
                withdrawals += inserted;
            }
            _ => continue,
        };
    }

    set_l1_head(db_tx, chain.tip().num_hash())?;
    info!(block_range = ?range, %deposits, %withdrawals, "Committed chain events");

    Ok(())
}

/// Decode chain of blocks into a flattened list of receipt logs with their index in the block, and
/// filter only [L1StandardBridgeEvents].
fn decode_chain_into_events(
    chain: &Chain,
) -> impl Iterator<
    Item = (&RecoveredBlock<Block>, &TransactionSigned, usize, &Log, L1StandardBridgeEvents),
> {
    chain
        // Get all blocks and receipts
        .blocks_and_receipts()
        // Get all logs, numbered per block
        .flat_map(|(block, receipts)| {
            block
                .body()
                .transactions_iter()
                .zip(receipts.iter())
                .flat_map(|(tx, receipt)| receipt.logs.iter().map(move |log| (tx, log)))
                .enumerate()
                .map(move |(log_index, (tx, log))| (block, tx, log_index, log))
        })
        // Get all logs from expected bridge contracts
        .filter(|(_, _, _, log)| OP_BRIDGES.contains(&log.address))
        // Decode and filter bridge events
        .filter_map(|(block, tx, log_index, log)| {
            L1StandardBridgeEvents::decode_raw_log(log.topics(), &log.data.data)
                .ok()
                .map(|event| (block.as_ref(), tx, log_index, log, event))
        })
}

fn main() -> eyre::Result<()> {
    reth::cli::Cli::parse_args().run(|builder, _| async move {
        let handle = builder
            .node(EthereumNode::default())
            .install_exex("OPBridge", move |ctx| {
                // Rust seems to trigger a bogus higher-ranked lifetime error when using
                // just an async closure here -- using `spawn_blocking` avoids this
                // particular issue.
                //
                // To avoid the higher ranked lifetime error we use `spawn_blocking`
                // which will move the closure to another blocking-allowed thread,
                // then execute.
                //
                // Source: https://github.com/vados-cosmonic/wasmCloud/commit/440e8c377f6b02f45eacb02692e4d2fabd53a0ec
                tokio::task::spawn_blocking(move || {
                    tokio::runtime::Handle::current().block_on(async move {
                        // The last L1 block in the database is only valid for the chain of this
                        // node.
                        let connection =
                            Connection::open(ctx.config.datadir().data_dir().join(DATABASE_PATH))?;
                        init(ctx, connection).await
                    })
                })
                .map(|result| result.map_err(Into::into).and_then(|result| result))
            })
            .launch_with_debug_capabilities()
            .await?;

        handle.wait_for_node_exit().await
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::TxLegacy;
    use alloy_eips::eip7685::Requests;
    use alloy_primitives::{Address, TxKind, U256};
    use alloy_sol_types::SolEvent;
    use reth::api::Block as _;
    use reth_ethereum_primitives::{
        Block, BlockBody, Receipt, Transaction, TransactionSigned, TxType,
    };
    use reth_execution_types::{Chain, ExecutionOutcome};
    use reth_exex::{ExExNotification, ExExNotifications, Wal};
    use reth_exex_test_utils::{test_exex_context, PollOnce};
    use reth_primitives_traits::{BlockBody as _, Header, Log};
    use reth_provider::{BlockWriter, DBProvider, DatabaseProviderFactory, StageCheckpointWriter};
    use reth_stages_types::StageCheckpoint;
    use reth_testing_utils::generators::sign_tx_with_random_key_pair;
    use rusqlite::Connection;
    use std::{collections::BTreeMap, pin::pin, sync::Arc, thread, time::Duration};
    use tokio::sync::mpsc;

    /// Given the address of a bridge contract and an event, construct a transaction signed with a
    /// random private key and a receipt for that transaction.
    fn construct_tx_and_receipt<E: SolEvent>(
        to: Address,
        event: E,
    ) -> eyre::Result<(TransactionSigned, Receipt)> {
        let tx = Transaction::Legacy(TxLegacy { to: TxKind::Call(to), ..Default::default() });
        let log = Log::new(
            to,
            event.encode_topics().into_iter().map(|topic| topic.0).collect(),
            event.encode_data().into(),
        )
        .ok_or_else(|| eyre::eyre!("failed to encode event"))?;
        #[allow(clippy::needless_update)] // side-effect of optimism fields
        let receipt = Receipt {
            tx_type: TxType::Legacy,
            success: true,
            cumulative_gas_used: 0,
            logs: vec![log],
            ..Default::default()
        };
        Ok((sign_tx_with_random_key_pair(&mut rand::rng(), tx), receipt))
    }

    /// Construct a deposit event with random addresses.
    fn deposit(amount: u64) -> ETHBridgeInitiated {
        ETHBridgeInitiated {
            from: Address::random(),
            to: Address::random(),
            amount: U256::from(amount),
            extraData: Default::default(),
        }
    }

    /// Construct a withdrawal event with random addresses.
    fn withdrawal(amount: u64) -> ETHBridgeFinalized {
        ETHBridgeFinalized {
            from: Address::random(),
            to: Address::random(),
            amount: U256::from(amount),
            extraData: Default::default(),
        }
    }

    /// Construct a chain with one block on top of `parent` that contains the given transactions.
    fn construct_chain(
        parent: BlockNumHash,
        transactions: Vec<(TransactionSigned, Receipt)>,
    ) -> Chain {
        let (transactions, receipts) = transactions.into_iter().unzip();
        let number = parent.number + 1;
        let body = BlockBody { transactions, ..Default::default() };
        let block = Block {
            header: Header {
                number,
                parent_hash: parent.hash,
                transactions_root: body.calculate_tx_root(),
                ..Default::default()
            },
            body,
        }
        .seal_slow()
        .try_recover()
        .unwrap();
        let outcome = ExecutionOutcome::new(
            Default::default(),
            vec![receipts],
            number,
            vec![Requests::default()],
        );
        Chain::new(vec![block], outcome, BTreeMap::new())
    }

    /// Block number, transaction hash, amount and log index of a stored event.
    type StoredEvent = (u64, String, String, Option<u64>);

    /// Read all events of a table in the order in which they were stored.
    fn stored_events(connection: &Connection, table: &str) -> rusqlite::Result<Vec<StoredEvent>> {
        connection
            .prepare(&format!(
                "SELECT block_number, tx_hash, amount, log_index FROM {table} ORDER BY id"
            ))?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))?
            .collect()
    }

    #[tokio::test]
    async fn test_exex() -> eyre::Result<()> {
        // Initialize the test Execution Extension context with all dependencies
        let (ctx, handle) = test_exex_context().await?;
        let genesis = ctx.head;
        // Create a temporary database file, so we can access it later for assertions
        let db_file = tempfile::NamedTempFile::new()?;

        // Initialize the ExEx
        let mut exex = pin!(super::init(ctx, Connection::open(&db_file)?).await?);

        // Generate random "from" and "to" addresses for deposit and withdrawal events
        let from_address = Address::random();
        let to_address = Address::random();

        // Construct deposit event, transaction and receipt
        let deposit_event = L1StandardBridge::ETHBridgeInitiated {
            from: from_address,
            to: to_address,
            amount: U256::from(100),
            extraData: Default::default(),
        };
        let (deposit_tx, deposit_tx_receipt) =
            construct_tx_and_receipt(OP_BRIDGES[0], deposit_event.clone())?;

        // Construct withdrawal event, transaction and receipt
        let withdrawal_event = L1StandardBridge::ETHBridgeFinalized {
            from: from_address,
            to: to_address,
            amount: U256::from(200),
            extraData: Default::default(),
        };
        let (withdrawal_tx, withdrawal_tx_receipt) =
            construct_tx_and_receipt(OP_BRIDGES[1], withdrawal_event.clone())?;

        // Construct a chain on top of genesis
        let chain = construct_chain(
            genesis,
            vec![(deposit_tx, deposit_tx_receipt), (withdrawal_tx, withdrawal_tx_receipt)],
        );
        let block = chain.tip().clone();

        // Send a notification that the chain has been committed
        handle.send_notification_chain_committed(chain.clone()).await?;
        // Poll the ExEx once, it will process the notification that we just sent
        exex.poll_once().await?;

        let connection = Connection::open(&db_file)?;
        assert_eq!(get_l1_head(&connection)?, Some(block.num_hash()));

        // Assert that the deposit event was parsed correctly and inserted into the database
        let deposits: Vec<(u64, String, String, String, String, String)> = connection
            .prepare(r#"SELECT block_number, contract_address, "from", "to", amount, tx_hash FROM deposits"#)?
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(deposits.len(), 1);
        assert_eq!(
            deposits[0],
            (
                block.number,
                OP_BRIDGES[0].to_string(),
                from_address.to_string(),
                to_address.to_string(),
                deposit_event.amount.to_string(),
                block.body().transactions[0].hash().to_string()
            )
        );

        // Assert that the withdrawal event was parsed correctly and inserted into the database
        let withdrawals: Vec<(u64, String, String, String, String, String)> = connection
            .prepare(r#"SELECT block_number, contract_address, "from", "to", amount, tx_hash FROM withdrawals"#)?
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(withdrawals.len(), 1);
        assert_eq!(
            withdrawals[0],
            (
                block.number,
                OP_BRIDGES[1].to_string(),
                from_address.to_string(),
                to_address.to_string(),
                withdrawal_event.amount.to_string(),
                block.body().transactions[1].hash().to_string()
            )
        );

        // Send a notification that the same chain has been reverted
        handle.send_notification_chain_reverted(chain).await?;
        // Poll the ExEx once, it will process the notification that we just sent
        exex.poll_once().await?;

        // Assert that the head was reverted to the fork block
        assert_eq!(get_l1_head(&connection)?, Some(genesis));

        // Assert that the deposit was removed from the database
        let deposits = connection
            .prepare(r#"SELECT block_number, contract_address, "from", "to", amount, tx_hash FROM deposits"#)?
            .query_map([], |_| {
                Ok(())
            })?
            .count();
        assert_eq!(deposits, 0);

        // Assert that the withdrawal was removed from the database
        let withdrawals = connection
            .prepare(r#"SELECT block_number, contract_address, "from", "to", amount, tx_hash FROM withdrawals"#)?
            .query_map([], |_| {
                Ok(())
            })?
            .count();
        assert_eq!(withdrawals, 0);

        Ok(())
    }

    #[tokio::test]
    async fn stores_every_event_of_a_transaction() -> eyre::Result<()> {
        let (ctx, handle) = test_exex_context().await?;
        let genesis = ctx.head;
        let db_file = tempfile::NamedTempFile::new()?;
        let mut exex = pin!(super::init(ctx, Connection::open(&db_file)?).await?);
        let connection = Connection::open(&db_file)?;

        // The first log of the block is not from a bridge contract, but it counts for the log index
        let other = construct_tx_and_receipt(Address::random(), deposit(1))?;
        let (tx, mut receipt) = construct_tx_and_receipt(OP_BRIDGES[0], deposit(2))?;
        receipt.logs.extend(construct_tx_and_receipt(OP_BRIDGES[0], withdrawal(3))?.1.logs);
        receipt.logs.extend(construct_tx_and_receipt(OP_BRIDGES[0], deposit(4))?.1.logs);
        receipt.logs.extend(construct_tx_and_receipt(OP_BRIDGES[0], withdrawal(5))?.1.logs);
        let tx_hash = tx.hash().to_string();
        let chain = construct_chain(genesis, vec![other, (tx, receipt)]);

        // Re-delivering the same block leaves stored events and head intact
        for _ in 0..2 {
            handle.send_notification_chain_committed(chain.clone()).await?;
            exex.poll_once().await?;

            assert_eq!(get_l1_head(&connection)?, Some(chain.tip().num_hash()));
            assert_eq!(
                stored_events(&connection, "deposits")?,
                [
                    (1, tx_hash.clone(), "2".to_string(), Some(1)),
                    (1, tx_hash.clone(), "4".to_string(), Some(3)),
                ]
            );
            assert_eq!(
                stored_events(&connection, "withdrawals")?,
                [
                    (1, tx_hash.clone(), "3".to_string(), Some(2)),
                    (1, tx_hash.clone(), "5".to_string(), Some(4)),
                ]
            );
        }

        handle.send_notification_chain_reverted(chain).await?;
        exex.poll_once().await?;
        assert_eq!(get_l1_head(&connection)?, Some(genesis));
        assert_eq!(stored_events(&connection, "deposits")?, []);
        assert_eq!(stored_events(&connection, "withdrawals")?, []);

        Ok(())
    }

    #[tokio::test]
    async fn replaces_events_of_lost_blocks() -> eyre::Result<()> {
        let db_file = tempfile::NamedTempFile::new()?;
        let (ctx, handle) = test_exex_context().await?;
        let genesis = ctx.head;

        let (tx, receipt) = construct_tx_and_receipt(OP_BRIDGES[0], deposit(1))?;
        let tx_hash = tx.hash().to_string();

        let mut lost_chain = construct_chain(genesis, Vec::new());
        let block_2 =
            construct_chain(lost_chain.tip().num_hash(), vec![(tx.clone(), receipt.clone())]);
        lost_chain.append_chain(block_2).unwrap();
        let lost_head = lost_chain.tip().num_hash();
        let lost_notification = ExExNotification::ChainCommitted { new: Arc::new(lost_chain) };

        let mut exex = Box::pin(super::init(ctx, Connection::open(&db_file)?).await?);
        handle.notifications_tx.send(lost_notification.clone()).await?;
        exex.poll_once().await?;

        let connection = Connection::open(&db_file)?;
        assert_eq!(get_l1_head(&connection)?, Some(lost_head));
        assert_eq!(
            stored_events(&connection, "deposits")?,
            [(2, tx_hash.clone(), "1".to_string(), Some(0))]
        );
        drop(exex);

        // The node was killed before it persisted blocks 1 and 2, so only its WAL contains them.
        // On restart, `set_notifications_with_head` causes reth to revert the lost blocks first.
        let (mut ctx, _handle) = test_exex_context().await?;
        let wal_directory = tempfile::tempdir()?;
        let wal = Wal::new(wal_directory.path())?;
        wal.commit(&lost_notification)?;
        let (notifications_tx, notifications_rx) = mpsc::channel(1);
        ctx.notifications = ExExNotifications::new(
            genesis,
            ctx.provider().clone(),
            ctx.evm_config().clone(),
            notifications_rx,
            wal.handle(),
        );

        let mut exex = pin!(super::init(ctx, Connection::open(&db_file)?).await?);
        exex.poll_once().await?;
        assert_eq!(get_l1_head(&connection)?, Some(genesis));
        assert_eq!(stored_events(&connection, "deposits")?, []);

        // After the restart, the transaction is in block 1 of the new chain.
        let new_chain = construct_chain(genesis, vec![(tx, receipt)]);
        let new_head = new_chain.tip().num_hash();
        notifications_tx
            .send(ExExNotification::ChainCommitted { new: Arc::new(new_chain) })
            .await?;
        exex.poll_once().await?;

        assert_eq!(get_l1_head(&connection)?, Some(new_head));
        assert_eq!(
            stored_events(&connection, "deposits")?,
            [(1, tx_hash, "1".to_string(), Some(0))]
        );

        Ok(())
    }

    #[tokio::test]
    async fn blocks_without_events_do_not_wait_for_readers() -> eyre::Result<()> {
        let (ctx, handle) = test_exex_context().await?;
        let genesis = ctx.head;
        let db_file = tempfile::NamedTempFile::new()?;
        let mut exex = pin!(super::init(ctx, Connection::open(&db_file)?).await?);
        let connection = Connection::open(&db_file)?;

        let deposit = construct_tx_and_receipt(OP_BRIDGES[0], deposit(1))?;
        let block_1 = construct_chain(genesis, vec![deposit]);
        handle.send_notification_chain_committed(block_1.clone()).await?;
        exex.poll_once().await?;

        // An open query keeps a read transaction open on the database
        let mut statement = connection.prepare("SELECT id FROM deposits")?;
        let mut rows = statement.query(())?;
        assert!(rows.next()?.is_some());

        let block_2 = construct_chain(block_1.tip().num_hash(), Vec::new());
        handle.send_notification_chain_committed(block_2.clone()).await?;
        exex.poll_once().await?;

        // Close the read snapshot before checking the newly committed head on the same connection
        drop(rows);
        drop(statement);
        assert_eq!(get_l1_head(&connection)?, Some(block_2.tip().num_hash()));

        Ok(())
    }

    #[tokio::test]
    async fn waits_for_other_writers() -> eyre::Result<()> {
        let (ctx, handle) = test_exex_context().await?;
        let genesis = ctx.head;
        let db_file = tempfile::NamedTempFile::new()?;
        let mut exex = pin!(super::init(ctx, Connection::open(&db_file)?).await?);

        let connection = Connection::open(&db_file)?;
        connection.execute_batch("BEGIN IMMEDIATE")?;
        let writer = thread::spawn(move || {
            thread::sleep(Duration::from_millis(100));
            connection.execute_batch("COMMIT")
        });

        let deposit = construct_tx_and_receipt(OP_BRIDGES[0], deposit(1))?;
        handle.send_notification_chain_committed(construct_chain(genesis, vec![deposit])).await?;
        exex.poll_once().await?;
        writer.join().unwrap()?;

        Ok(())
    }

    #[tokio::test]
    async fn migrates_tables_without_log_index() -> eyre::Result<()> {
        let old = construct_tx_and_receipt(OP_BRIDGES[0], deposit(1))?;
        let (tx, mut receipt) = construct_tx_and_receipt(OP_BRIDGES[0], deposit(2))?;
        receipt.logs.extend(construct_tx_and_receipt(OP_BRIDGES[0], deposit(3))?.1.logs);
        let old_tx_hash = old.0.hash().to_string();
        let tx_hash = tx.hash().to_string();

        // Create the tables of the earlier version. It stored the first event of the second
        // transaction, and then the second event stopped the node.
        let db_file = tempfile::NamedTempFile::new()?;
        let mut connection = Connection::open(&db_file)?;
        for table in ["deposits", "withdrawals"] {
            connection.execute_batch(&format!(
                r#"
                CREATE TABLE {table} (
                    id               INTEGER PRIMARY KEY,
                    block_number     INTEGER NOT NULL,
                    tx_hash          TEXT NOT NULL UNIQUE,
                    contract_address TEXT NOT NULL,
                    "from"           TEXT NOT NULL,
                    "to"             TEXT NOT NULL,
                    amount           TEXT NOT NULL
                );
                "#
            ))?;
        }
        for (block_number, tx_hash, amount) in [(1, &old_tx_hash, "1"), (2, &tx_hash, "2")] {
            connection.execute(
                r#"
                INSERT INTO deposits (block_number, tx_hash, contract_address, "from", "to", amount)
                VALUES (?, ?, '', '', '', ?)
                "#,
                (block_number, tx_hash, amount),
            )?;
        }

        let (ctx, handle) = test_exex_context().await?;
        let genesis = ctx.head;
        let chain_1 = construct_chain(genesis, vec![old]);
        let head_1 = chain_1.tip().num_hash();
        let provider = ctx.provider().database_provider_rw()?;
        provider.insert_block(chain_1.tip())?;
        provider.save_stage_checkpoint(StageId::Execution, StageCheckpoint::new(head_1.number))?;
        provider.commit()?;

        let mut exex = pin!(super::init(ctx, Connection::open(&db_file)?).await?);
        assert_eq!(get_l1_head(&connection)?, Some(head_1));
        assert_eq!(
            stored_events(&connection, "deposits")?,
            [
                (1, old_tx_hash.clone(), "1".to_string(), None),
                (2, tx_hash.clone(), "2".to_string(), None),
            ]
        );

        // The node was killed before it persisted the second block, so it commits the block again
        let chain_2 = construct_chain(head_1, vec![(tx, receipt)]);
        handle.send_notification_chain_committed(chain_2.clone()).await?;
        exex.poll_once().await?;
        // Another start must not migrate the tables again
        create_tables(&mut connection)?;
        assert_eq!(
            stored_events(&connection, "deposits")?,
            [
                (1, old_tx_hash, "1".to_string(), None),
                (2, tx_hash.clone(), "2".to_string(), Some(0)),
                (2, tx_hash, "3".to_string(), Some(1)),
            ]
        );

        // The event without a log index can still be reverted along with the tip
        let mut full_chain = chain_1;
        full_chain.append_chain(chain_2).unwrap();
        handle.send_notification_chain_reverted(full_chain).await?;
        exex.poll_once().await?;
        assert_eq!(get_l1_head(&connection)?, Some(genesis));
        assert_eq!(stored_events(&connection, "deposits")?, []);

        Ok(())
    }

    #[tokio::test]
    async fn continues_after_l1_block_of_first_start() -> eyre::Result<()> {
        let db_file = tempfile::NamedTempFile::new()?;
        let (ctx, _handle) = test_exex_context().await?;

        // The node was stopped during its first pipeline sync, so `ctx.head` is still the genesis.
        let chain = construct_chain(ctx.head, Vec::new());
        let l1_head = chain.tip().num_hash();
        let provider = ctx.provider().database_provider_rw()?;
        provider.insert_block(chain.tip())?;
        provider.save_stage_checkpoint(StageId::Execution, StageCheckpoint::new(l1_head.number))?;
        provider.commit()?;

        let _exex = super::init(ctx, Connection::open(&db_file)?).await?;
        let connection = Connection::open(&db_file)?;
        assert_eq!(get_l1_head(&connection)?, Some(l1_head));

        // On the next start, the stored head is preserved even if the node head differs.
        let (ctx, _handle) = test_exex_context().await?;
        let _exex = super::init(ctx, Connection::open(&db_file)?).await?;
        assert_eq!(get_l1_head(&connection)?, Some(l1_head));

        Ok(())
    }

    #[tokio::test]
    async fn skips_l1_blocks_committed_again() -> eyre::Result<()> {
        let db_file = tempfile::NamedTempFile::new()?;
        let (ctx, handle) = test_exex_context().await?;
        let genesis = ctx.head;
        let mut exex = pin!(super::init(ctx, Connection::open(&db_file)?).await?);
        let connection = Connection::open(&db_file)?;

        let first_tx = construct_tx_and_receipt(OP_BRIDGES[0], deposit(5))?;
        let first_hash = first_tx.0.hash().to_string();
        let mut chain = construct_chain(genesis, vec![first_tx]);
        handle.send_notification_chain_committed(chain.clone()).await?;
        exex.poll_once().await?;

        // Overlapping notification starting from block 1 and ending at block 2
        let second_tx = construct_tx_and_receipt(OP_BRIDGES[0], deposit(3))?;
        let second_hash = second_tx.0.hash().to_string();
        let next = construct_chain(chain.tip().num_hash(), vec![second_tx]);
        chain.append_chain(next).unwrap();
        handle.send_notification_chain_committed(chain.clone()).await?;
        exex.poll_once().await?;

        assert_eq!(get_l1_head(&connection)?, Some(chain.tip().num_hash()));
        assert_eq!(
            stored_events(&connection, "deposits")?,
            [(1, first_hash, "5".to_string(), Some(0)), (2, second_hash, "3".to_string(), Some(0)),]
        );

        Ok(())
    }

    #[tokio::test]
    async fn reverts_only_processed_l1_blocks() -> eyre::Result<()> {
        let db_file = tempfile::NamedTempFile::new()?;
        let (ctx, handle) = test_exex_context().await?;
        let genesis = ctx.head;
        let mut exex = pin!(super::init(ctx, Connection::open(&db_file)?).await?);
        let connection = Connection::open(&db_file)?;

        let first_tx = construct_tx_and_receipt(OP_BRIDGES[0], deposit(5))?;
        let mut chain = construct_chain(genesis, vec![first_tx]);
        handle.send_notification_chain_committed(chain.clone()).await?;
        exex.poll_once().await?;

        // Revert includes an unprocessed block 2 above `l1_head`
        let second_tx = construct_tx_and_receipt(OP_BRIDGES[0], deposit(3))?;
        let next = construct_chain(chain.tip().num_hash(), vec![second_tx]);
        chain.append_chain(next).unwrap();
        handle.send_notification_chain_reverted(chain).await?;
        exex.poll_once().await?;

        assert_eq!(get_l1_head(&connection)?, Some(genesis));
        assert_eq!(stored_events(&connection, "deposits")?, []);

        Ok(())
    }

    #[tokio::test]
    async fn replaces_reorged_l1_blocks() -> eyre::Result<()> {
        let db_file = tempfile::NamedTempFile::new()?;
        let (ctx, handle) = test_exex_context().await?;
        let genesis = ctx.head;
        let mut exex = pin!(super::init(ctx, Connection::open(&db_file)?).await?);
        let connection = Connection::open(&db_file)?;

        let old_tx = construct_tx_and_receipt(OP_BRIDGES[0], deposit(5))?;
        let new_tx = construct_tx_and_receipt(OP_BRIDGES[0], deposit(3))?;
        let new_hash = new_tx.0.hash().to_string();
        let old = construct_chain(genesis, vec![old_tx]);
        let new = construct_chain(genesis, vec![new_tx]);
        let l1_head = new.tip().num_hash();

        handle.send_notification_chain_committed(old.clone()).await?;
        exex.poll_once().await?;
        handle.send_notification_chain_reorged(old, new).await?;
        exex.poll_once().await?;

        assert_eq!(get_l1_head(&connection)?, Some(l1_head));
        assert_eq!(
            stored_events(&connection, "deposits")?,
            [(1, new_hash, "3".to_string(), Some(0))]
        );

        Ok(())
    }

    #[tokio::test]
    async fn skips_reverts_of_unprocessed_l1_blocks() -> eyre::Result<()> {
        let db_file = tempfile::NamedTempFile::new()?;
        let (ctx, handle) = test_exex_context().await?;
        let genesis = ctx.head;
        let mut exex = pin!(super::init(ctx, Connection::open(&db_file)?).await?);
        let connection = Connection::open(&db_file)?;

        let replaced_tx = construct_tx_and_receipt(OP_BRIDGES[0], deposit(3))?;
        let replaced =
            construct_chain(BlockNumHash::new(0, B256::with_last_byte(1)), vec![replaced_tx]);

        let first_tx = construct_tx_and_receipt(OP_BRIDGES[0], deposit(5))?;
        let first_hash = first_tx.0.hash().to_string();
        let mut chain = construct_chain(genesis, vec![first_tx]);
        handle.send_notification_chain_committed(chain.clone()).await?;
        exex.poll_once().await?;

        // The ExEx already processed block 1 of the new chain before getting the reorg.
        let second_tx = construct_tx_and_receipt(OP_BRIDGES[0], deposit(2))?;
        let second_hash = second_tx.0.hash().to_string();
        let next = construct_chain(chain.tip().num_hash(), vec![second_tx]);
        chain.append_chain(next).unwrap();
        let l1_head = chain.tip().num_hash();
        handle.send_notification_chain_reorged(replaced, chain).await?;
        exex.poll_once().await?;

        assert_eq!(get_l1_head(&connection)?, Some(l1_head));
        assert_eq!(
            stored_events(&connection, "deposits")?,
            [(1, first_hash, "5".to_string(), Some(0)), (2, second_hash, "2".to_string(), Some(0)),]
        );

        Ok(())
    }

    #[tokio::test]
    async fn rejects_replaced_and_mixed_branch_l1_blocks() -> eyre::Result<()> {
        let db_file = tempfile::NamedTempFile::new()?;
        let (ctx, _handle) = test_exex_context().await?;
        let genesis = ctx.head;
        let _exex = super::init(ctx, Connection::open(&db_file)?).await?;
        let connection = Connection::open(&db_file)?;

        let chain = construct_chain(genesis, Vec::new());
        commit(&connection, &chain)?;
        let l1_head = chain.tip().num_hash();

        let other = construct_chain(BlockNumHash::new(0, B256::with_last_byte(1)), Vec::new());
        assert_eq!(
            commit(&connection, &other).unwrap_err().to_string(),
            format!(
                "committed L1 blocks 1..=1 don't follow the last processed L1 block {l1_head:?}, restart the node to continue from it"
            )
        );
        assert_eq!(
            revert(&connection, &other, None).unwrap_err().to_string(),
            format!(
                "reverted L1 blocks 1..=1 don't contain the last processed L1 block {l1_head:?}, restart the node to continue from it"
            )
        );

        // Non-contiguous chain with blocks from two different branches
        let first = construct_chain(l1_head, Vec::new());
        let second = construct_chain(BlockNumHash::new(2, B256::with_last_byte(1)), Vec::new());
        let blocks = first.blocks_iter().chain(second.blocks_iter()).cloned();
        let mixed = Chain::new(blocks, ExecutionOutcome::default(), BTreeMap::new());
        assert_eq!(
            commit(&connection, &mixed).unwrap_err().to_string(),
            format!(
                "committed L1 blocks 2..=3 don't follow the last processed L1 block {l1_head:?}, restart the node to continue from it"
            )
        );
        assert_eq!(get_l1_head(&connection)?, Some(l1_head));

        Ok(())
    }

    #[tokio::test]
    async fn stores_notifications_as_a_whole() -> eyre::Result<()> {
        let db_file = tempfile::NamedTempFile::new()?;
        let (ctx, handle) = test_exex_context().await?;
        let genesis = ctx.head;
        let mut exex = Box::pin(super::init(ctx, Connection::open(&db_file)?).await?);
        let connection = Connection::open(&db_file)?;

        let old_tx = construct_tx_and_receipt(OP_BRIDGES[0], deposit(5))?;
        let old_hash = old_tx.0.hash().to_string();
        let old = construct_chain(genesis, vec![old_tx]);
        let old_head = old.tip().num_hash();
        handle.send_notification_chain_committed(old.clone()).await?;
        exex.poll_once().await?;

        // Reorg whose revert succeeds inside the transaction, then commit fails due to a
        // disconnected new chain. Both the reverted event and `l1_head` must be rolled back.
        let bad_new = construct_chain(BlockNumHash::new(0, B256::with_last_byte(1)), Vec::new());
        handle.send_notification_chain_reorged(old, bad_new).await?;
        assert!(exex.poll_once().await.is_err());
        drop(exex);

        assert_eq!(get_l1_head(&connection)?, Some(old_head));
        assert_eq!(
            stored_events(&connection, "deposits")?,
            [(1, old_hash, "5".to_string(), Some(0))]
        );

        Ok(())
    }
}
