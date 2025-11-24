#!/usr/bin/env python3
"""
Simple 2PC test client.

- Connects to API Gateway (OrderService)
- Sends two PlaceOrder requests through the gateway:
    1) A small order that should COMMIT
    2) A huge order that should ABORT (insufficient stock)

For each RPC call from the client, it prints:
    Phase <phase_name> of Node <node_id> sends RPC <rpc_name> to Phase <phase_name> of Node <node_id>.
"""

import sys
import grpc

import warehouse_pb2
import warehouse_pb2_grpc
from warehouse_logger import get_logger

# ==== Constants for assignment logging format ====
NODE_ID = "Client"
PHASE_DECISION = "DECISION"  # From the client's perspective, PlaceOrder is the decision phase.

API_GATEWAY_HOST = "api-gateway"
API_GATEWAY_PORT = 50050


def print_rpc_call(phase_name: str, src_node: str, rpc_name: str, dst_node: str):
    """
    Print a log line in the required format for client-side RPC calls.
    """
    msg = (
        f"Phase {phase_name} of Node {src_node} "
        f"sends RPC {rpc_name} to Phase {phase_name} of Node {dst_node}."
    )
    return msg


def run_place_order_scenario(stub, logger, scenario_name: str,
                             category: str, subcategory: str, item_count: int,
                             expected: str):
    """
    Run a single PlaceOrder scenario through the API Gateway.

    Args:
        stub: OrderServiceStub connected to API Gateway.
        logger: logger instance.
        scenario_name: descriptive name of the scenario.
        category, subcategory, item_count: fields of OrderRequest.
        expected: "commit" or "abort" (just for printing expectations).
    """
    logger.print_info("=" * 80)
    logger.print_info(f"🎯 Running scenario: {scenario_name}")
    logger.print_info(f"   Category={category}, Subcategory={subcategory}, Item={item_count}")
    logger.print_info(f"   Expected outcome: {expected.upper()}")

    request = warehouse_pb2.OrderRequest(
        category=category,
        subcategory=subcategory,
        item=item_count,
    )

    # Client-side RPC log in required format
    log_line = print_rpc_call(
        phase_name=PHASE_DECISION,
        src_node=NODE_ID,
        rpc_name="PlaceOrder",
        dst_node="APIGateway",
    )
    logger.print_info(log_line)

    try:
        response = stub.PlaceOrder(request)
        logger.print_success("✅ RPC PlaceOrder completed")
        logger.print_info(f"   Response.status = {response.status}")
        logger.print_info(f"   Response.left   = {response.left}")
    except grpc.RpcError as e:
        logger.print_error("❌ RPC PlaceOrder failed")
        logger.print_error(f"   gRPC status: {e.code().name}")
        logger.print_error(f"   details   : {e.details()}")
    except Exception as e:
        logger.print_error(f"❌ Unexpected error during PlaceOrder: {e}")


def main():
    logger = get_logger("TestClientSimple2PC")
    logger.print_info("🚀 Simple 2PC test client starting...")

    # Connect to API Gateway
    target = f"{API_GATEWAY_HOST}:{API_GATEWAY_PORT}"
    logger.print_info(f"🔌 Connecting to API Gateway at {target} ...")

    try:
        channel = grpc.insecure_channel(target)
        stub = warehouse_pb2_grpc.OrderServiceStub(channel)

        # (Optional) simple connectivity test
        # You can also call a cheap RPC like ListItems here if you want.

        # === Scenario 1: COMMIT example ===
        # Assumption: a small order for an existing item has enough stock.
        run_place_order_scenario(
            stub=stub,
            logger=logger,
            scenario_name="COMMIT example - small order",
            category="kitchen",       # or "fruits"
            subcategory="refrigerator",  # or "apple"
            item_count=1,
            expected="commit",
        )

        # === Scenario 2: ABORT example ===
        # Assumption: a very large order will exceed stock, so VoteOrder should return ABORT.
        run_place_order_scenario(
            stub=stub,
            logger=logger,
            scenario_name="ABORT example - huge order",
            category="kitchen",          # use the same category/subcategory
            subcategory="refrigerator",
            item_count=999999,           # deliberately much larger than any realistic stock
            expected="abort",
        )

        logger.print_success("🎉 All 2PC test scenarios finished.")
    except KeyboardInterrupt:
        logger.print_warning("⚠️ Interrupted by user.")
    except Exception as e:
        logger.print_error(f"❌ Fatal error in test client: {e}")
        sys.exit(1)
    finally:
        # Close the channel if it was created
        try:
            channel.close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
