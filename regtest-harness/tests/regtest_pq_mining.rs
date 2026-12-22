//! Real Zakura NU8 coinbase, restored from a mnemonic into an empty data directory.
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use zecd_regtest_harness::{
    pick_port, resolve_node_bin, RegtestNode, Zebrad, Zecd, ZecdConfig, ALT_MINER_ADDRESS,
};

const TIMEOUT: Duration = Duration::from_secs(180);

async fn synced(wallet: &Zecd, node: &Zebrad) {
    wallet
        .wait_until_synced_to_node(node, TIMEOUT)
        .await
        .expect("scan the node tip");
}

async fn mining_address(wallet: &Zecd) -> Value {
    for invalid in [
        json!([1, ["pq"], 0, "regular", true]),
        json!([0, ["pq"], 1, "regular", true]),
        json!([0, ["pq"], 0, "unknown", true]),
        json!([0, ["pq"], 0, "regular", "true"]),
        json!([0, ["pq"], 0, "regular", false]),
        json!([0, ["orchard"], 0, "regular", true]),
    ] {
        assert!(wallet
            .call("z_getaddressforaccount", invalid)
            .await
            .is_err());
    }
    let warning = wallet
        .call(
            "z_getaddressforaccount",
            json!([0, ["pq"], 0, "high-volume"]),
        )
        .await
        .unwrap_err();
    assert!(format!("{warning:?}").contains("publicly linked"));
    let request = json!([0, ["pq"], 0, "high-volume", true]);
    let result = wallet
        .call("z_getaddressforaccount", request)
        .await
        .expect("provision high-volume key");
    assert_eq!(result["receiver_types"], json!(["pq"]));
    assert_eq!(result["account"], 0);
    assert_eq!(result["diversifier_index"], 0);
    assert_eq!(
        result["address"],
        wallet
            .call("z_getaddressforaccount", json!([0, ["pq"], 0]))
            .await
            .unwrap()["address"]
    );
    assert!(wallet
        .call("z_getaddressforaccount", json!([0, ["pq"], 0, "regular"]))
        .await
        .is_err());
    let addr = result["address"].clone();
    let check = wallet
        .call("z_validateaddress", json!([addr]))
        .await
        .unwrap();
    assert_eq!(check["ismine"], true, "{check}");
    assert_eq!(check["receivers"], json!(["pq"]));
    addr
}

async fn receipts(wallet: &Zecd, address: &Value) -> Value {
    wallet
        .call("z_listunspent", json!([1, 9_999_999, false, [address]]))
        .await
        .expect("discover PQ rewards")
}

async fn txid(wallet: &Zecd, id: &Value) -> String {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let result = wallet
            .call("z_getoperationresult", json!([[id]]))
            .await
            .unwrap();
        if let Some(op) = result.as_array().unwrap().first() {
            assert_eq!(op["status"], "success", "{op}");
            return op["result"]["txid"].as_str().unwrap().to_owned();
        }
        assert!(Instant::now() < deadline, "wallet operation timed out");
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

#[tokio::test]
async fn restored_pool_shields_mature_pq_coinbase() {
    if !matches!(RegtestNode::from_env(), RegtestNode::Zakura) {
        eprintln!("SKIP PQ mining requires ZECD_REGTEST_NODE=zakura and ZAKURAD_BIN");
        return;
    }
    std::env::set_var("ZECD_REGTEST_NU63_HEIGHT", "8");
    std::env::set_var("ZECD_REGTEST_NU7_HEIGHT", "12");
    std::env::set_var("ZECD_REGTEST_NU8_HEIGHT", "15");
    let mut node = Zebrad::start(&resolve_node_bin().expect("ZAKURAD_BIN"))
        .await
        .unwrap();
    node.generate_blocks(18).await.unwrap();
    let mut cfg = ZecdConfig::new(node.rpc_port, pick_port().unwrap());
    cfg.transparent = true;
    let original = Zecd::start(&cfg).await.unwrap();
    node.generate_blocks(1).await.unwrap();
    synced(&original, &node).await;
    let pq = mining_address(&original).await;
    eprintln!("high-volume PQ address generated and profile locked");
    let phrase = original.mnemonic.clone().expect("fresh test wallet");
    node.restart_with_miner(pq.as_str().unwrap())
        .await
        .expect("configure PQ miner");
    node.generate_blocks(1).await.expect("mine a PQ coinbase");
    node.restart_with_miner(ALT_MINER_ADDRESS).await.unwrap();
    node.generate_blocks(98).await.unwrap();
    synced(&original, &node).await;
    let immature = receipts(&original, &pq).await;
    assert_eq!(immature.as_array().unwrap().len(), 1);
    assert_eq!(immature[0]["confirmations"], 99);
    assert_eq!(immature[0]["generated"], true);
    assert_eq!(immature[0]["spendable"], false);
    assert_eq!(
        original
            .call("z_getbalance", json!([pq, 1]))
            .await
            .unwrap()
            .as_f64(),
        Some(0.0)
    );

    let payout = Zecd::start(&ZecdConfig::new(node.rpc_port, pick_port().unwrap()))
        .await
        .unwrap();
    assert!(
        payout
            .call(
                "z_getaddressforaccount",
                json!([0, ["pq"], 0, "high-volume", true])
            )
            .await
            .is_err(),
        "the payout wallet has transparent receiving disabled"
    );
    let payout_receiver = payout
        .call("z_getaddressforaccount", json!([0, ["orchard"]]))
        .await
        .unwrap();
    assert_eq!(payout_receiver["receiver_types"], json!(["orchard"]));
    assert_eq!(
        payout
            .call(
                "z_getaddressforaccount",
                json!([0, ["orchard"], payout_receiver["diversifier_index"]]),
            )
            .await
            .unwrap(),
        payout_receiver
    );
    let dest = &payout_receiver["address"];
    let params = json!([pq, dest, null, 1]);
    let refused = original
        .call("z_shieldcoinbase", params.clone())
        .await
        .unwrap_err();
    assert!(
        format!("{refused:?}").contains("no mature PQ"),
        "{refused:?}"
    );
    eprintln!("coinbase identified and shielding rejected at 99 confirmations");
    drop(original);
    node.generate_blocks(1).await.unwrap();
    let mut restore = ZecdConfig::new(node.rpc_port, pick_port().unwrap());
    restore.transparent = true;
    restore.restore_mnemonic = Some(phrase);
    restore.birthday = Some(3);
    // A fresh restore without a mode choice must use regular mode, even if
    // this seed was previously used by a high-volume mining wallet.
    {
        let regular = Zecd::start(&restore).await.unwrap();
        synced(&regular, &node).await;
        let default_address = regular
            .call("z_getaddressforaccount", json!([0, ["pq"], 0, null, true]))
            .await
            .unwrap();
        assert_ne!(default_address["address"], pq);
        let explicit = regular
            .call("z_getaddressforaccount", json!([0, ["pq"], 0, "regular"]))
            .await
            .unwrap();
        assert_eq!(default_address, explicit);
        assert!(regular
            .call(
                "z_getaddressforaccount",
                json!([0, ["pq"], 0, "high-volume", true])
            )
            .await
            .is_err());
        eprintln!("seed restore defaults to regular and derives a distinct receiver");
    }
    restore.rpc_port = pick_port().unwrap();
    let mut wallet = Zecd::start(&restore).await.unwrap();
    synced(&wallet, &node).await;
    assert_eq!(mining_address(&wallet).await, pq);
    // A keys-only restore must remember the mode and the consent even after
    // the wallet loses every row in the scan database.
    wallet.restart_wiping_data_db().await.unwrap();
    synced(&wallet, &node).await;
    let recovered = receipts(&wallet, &pq).await;
    assert_eq!(
        wallet
            .call("z_listunspent", json!([100, 9_999_999, false, [pq]]))
            .await
            .unwrap(),
        recovered
    );
    assert_eq!(recovered[0]["txid"], immature[0]["txid"]);
    assert_eq!(recovered[0]["confirmations"], 100);
    assert_eq!(recovered[0]["spendable"], true);
    assert_eq!(
        wallet.call("z_getbalance", json!([pq, 1])).await.unwrap(),
        recovered[0]["amount"]
    );
    let history = wallet
        .call("gettransaction", json!([recovered[0]["txid"]]))
        .await
        .unwrap();
    assert_eq!(history["pqdetails"][0]["category"], "generate");
    assert_eq!(
        history["pqdetails"][0]["amountZat"],
        recovered[0]["amountZat"]
    );
    eprintln!("recovered the same address and mature reward at 100 confirmations");

    let plan = wallet
        .call("z_shieldcoinbase", params.clone())
        .await
        .expect("shield restored reward");
    assert_eq!(plan["shieldingUTXOs"], 1);
    let id = txid(&wallet, &plan["opid"]).await;
    wallet.restart(&restore).await.unwrap();
    synced(&wallet, &node).await;
    assert_eq!(
        wallet
            .call("z_getaddressforaccount", json!([0, ["pq"], 0]))
            .await
            .unwrap()["address"],
        pq
    );
    assert_eq!(
        receipts(&wallet, &pq).await,
        json!([]),
        "restart must preserve pending spends"
    );
    assert!(
        wallet.call("z_shieldcoinbase", params).await.is_err(),
        "cannot spend a pending reward twice"
    );
    node.generate_blocks(1).await.unwrap();
    synced(&payout, &node).await;
    synced(&wallet, &node).await;
    let tx = node.rpc("getrawtransaction", json!([id, 1])).await.unwrap();
    assert_eq!(tx["version"], 7);
    assert_eq!(tx["pqvin"][0]["txid"], recovered[0]["txid"]);
    assert_eq!(tx["vout"], json!([]));
    assert!(tx["pqvout"].is_null() || tx["pqvout"] == json!([]));
    // zecd must describe the sweep's PQ inputs, and the reward's PQ output, as the node does.
    // The node also names how each input is authorized, which zecd leaves out.
    let mut node_inputs = tx["pqvin"].clone();
    for input in node_inputs.as_array_mut().unwrap() {
        input.as_object_mut().unwrap().remove("sighashVariant");
    }
    let decoded = wallet
        .call("getrawtransaction", json!([id, 1]))
        .await
        .unwrap();
    assert_eq!(decoded["pqvin"], node_inputs);
    assert!(decoded.get("pqvout").is_none());
    let reward = json!([recovered[0]["txid"], 1]);
    let from_node = node.rpc("getrawtransaction", reward.clone()).await.unwrap();
    let from_wallet = wallet.call("getrawtransaction", reward).await.unwrap();
    assert_eq!(from_wallet["pqvout"], from_node["pqvout"]);
    assert!(from_wallet.get("pqvin").is_none());
    assert_eq!(receipts(&wallet, &pq).await, json!([]));
    // The shielded anchor for minconf=1 becomes spendable on the next block.
    node.generate_blocks(1).await.unwrap();
    synced(&payout, &node).await;
    let balance = payout
        .call("z_getbalance", json!([dest, 1]))
        .await
        .unwrap()
        .as_f64()
        .unwrap();
    let notes = payout.call("listunspent", json!([1])).await.unwrap();
    let note = notes
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["txid"] == id)
        .expect("the payout wallet received the mined sweep");
    assert_eq!(note["pool"], "ironwood");
    assert_eq!(note["amount"].as_f64(), Some(balance));
    assert!(
        balance > 0.0 && balance < recovered[0]["amount"].as_f64().unwrap(),
        "balance {balance}"
    );
    eprintln!("mined v7 sweep {id}, payout wallet received {balance} ZEC");
    let worker = wallet
        .call("getnewaddress", json!(["", "orchard"]))
        .await
        .unwrap();
    let op = payout
        .call(
            "z_sendmany",
            json!([dest,[{"address":worker,"amount":0.01}],1]),
        )
        .await
        .unwrap();
    let payment = txid(&payout, &op).await;
    node.generate_blocks(2).await.unwrap();
    synced(&wallet, &node).await;
    assert_eq!(
        wallet
            .call("z_getbalance", json!([worker, 1]))
            .await
            .unwrap()
            .as_f64(),
        Some(0.01)
    );
    eprintln!("confirmed worker payout {payment}");
}
