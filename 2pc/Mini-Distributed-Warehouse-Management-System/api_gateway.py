#!/usr/bin/env python3
"""
API Gateway - 顶层服务
根据请求类别路由到相应的服务
端口: 50050
"""

import grpc
import time
import signal
import sys
from concurrent import futures
import uuid
import warehouse_pb2
import warehouse_pb2_grpc
from warehouse_logger import get_logger

NODE_ID = "APIGateway"
PHASE_VOTING = "VOTING"
PHASE_DECISION = "DECISION"

class APIGateway(warehouse_pb2_grpc.OrderServiceServicer):
    """
    API Gateway - 顶层网关服务
    根据请求类别路由到相应的服务
    """
    
    def __init__(self, 
                 food_service_host='food-service', food_service_port=50052,
                 electronics_service_host='electronics-service', electronics_service_port=50051):
        """Initialize API Gateway"""
        self.logger = get_logger('APIGateway')
        
        # Connect to middle-layer services
        self.food_service_channel = grpc.insecure_channel(f'{food_service_host}:{food_service_port}')
        self.food_service_stub = warehouse_pb2_grpc.OrderServiceStub(self.food_service_channel)
        
        self.electronics_service_channel = grpc.insecure_channel(f'{electronics_service_host}:{electronics_service_port}')
        self.electronics_service_stub = warehouse_pb2_grpc.OrderServiceStub(self.electronics_service_channel)
        
        self.logging_enabled = True  # Enable logging by default
        self.logger.print_success("API Gateway initialized")
        self.logger.print_info(f"FoodService: {food_service_host}:{food_service_port}")
        self.logger.print_info(f"ElectronicsService: {electronics_service_host}:{electronics_service_port}")
    
    def _log_operation(self, service_name, operation, request_data, response_data, client_ip, success=True, error_message=None):
        """条件日志记录方法"""
        if self.logging_enabled:
            from logger_client import logger_client
            self._log_operation(
                service_name=service_name,
                operation=operation,
                request_data=request_data,
                response_data=response_data,
                client_ip=client_ip,
                success=success,
                error_message=error_message
            )
    
    def _route_request(self, request):
        """根据请求类别路由到相应服务"""
        category = request.category.lower()
        
        if category in ['food', 'fruits', 'vegetables', 'fresh']: 
            return self.food_service_stub
        elif category in ['electronics', 'appliance', 'kitchen', 'living']:
            return self.electronics_service_stub
        else:
            # Default route to ElectronicsService
            return self.electronics_service_stub
    
    def PlaceOrder(self, request, context):
        """处理下单请求 - 使用 2PC voting 再路由到相应服务"""
        try:
            # ★★ server 侧：APIGateway 收到客户端发来的 PlaceOrder
            src_node_id = "Client"  # 或者 "TestClient"
            self.logger.print_info(
                f"Phase {PHASE_DECISION} of Node {src_node_id} "
                f"sends RPC PlaceOrder to Phase {PHASE_DECISION} of Node {NODE_ID}"
            )

            self.logger.print_debug("PlaceOrder request received")
            self.logger.print_debug(
                f"Category: {request.category}, "
                f"Subcategory: {request.subcategory}, Item: {request.item}"
            )
            self.logger.print_debug(f"Client IP: {context.peer()}")

            # 1. 选择参与者（中间层服务作为 participant 代理）
            target_service = self._route_request(request)
            service_name = (
                "FoodService" if target_service == self.food_service_stub
                else "ElectronicsService"
            )
            self.logger.print_debug(f"Routing to {service_name}")

            # 2. 生成事务 ID
            tx_id = str(uuid.uuid4())
            self.logger.print_debug(f"[2PC] Start transaction tx={tx_id}")

            # 3. 构造 VoteRequest 并发送给 participant
            vote_request = warehouse_pb2.VoteRequest(
                transaction_id=tx_id,
                category=request.category,
                subcategory=request.subcategory,
                item=request.item,
            )

            # ★★ client 侧：投票阶段调用 VoteOrder 的打印
            dst_node_id = service_name  # "FoodService" 或 "ElectronicsService"
            self.logger.print_info(
                f"Phase {PHASE_VOTING} of Node {NODE_ID} "
                f"sends RPC VoteOrder to Phase {PHASE_VOTING} of Node {dst_node_id}"
            )

            self.logger.print_debug(
                f"[2PC] Sending VoteOrder to {service_name} for tx={tx_id}"
            )
            vote_response = target_service.VoteOrder(vote_request)

            # 4. 收集投票结果（这里只有一个参与者，也满足作业“单功能”的要求）
            if vote_response.decision != warehouse_pb2.VOTE_COMMIT:
                # 有参与者拒绝提交 -> 全局 Abort
                self.logger.print_warning(
                    f"[2PC] {service_name} voted ABORT for tx={tx_id}, reason={vote_response.reason}"
                )
                response = warehouse_pb2.OrderResponse(
                    status="abort",  # 或者 "vote-abort"
                    left=0,
                )
                return response

            self.logger.print_debug(
                f"[2PC] {service_name} voted COMMIT for tx={tx_id}, go to commit phase"
            )

            # ★★ client 侧：决策阶段调用 PlaceOrder 的打印
            dst_node_id = service_name
            self.logger.print_info(
                f"Phase {PHASE_DECISION} of Node {NODE_ID} "
                f"sends RPC PlaceOrder to Phase {PHASE_DECISION} of Node {dst_node_id}"
            )

            # 5. Commit phase：真正提交就调用原来的 PlaceOrder
            response = target_service.PlaceOrder(request)

            self.logger.print_debug(
                f"Response from {service_name}: status={response.status}, left={response.left}"
            )
            self.logger.print_debug("PlaceOrder completed successfully (2PC)")

            return response

        except grpc.RpcError as e:
            self.logger.print_error(f"PlaceOrder gRPC error: {e}")
            response = warehouse_pb2.OrderResponse(
                status="service unavailable",
                left=0,
            )
            return response
        except Exception as e:
            self.logger.print_error(f"PlaceOrder error: {e}")
            response = warehouse_pb2.OrderResponse(
                status="error",
                left=0,
            )
            return response
    
    def PutItem(self, request, context):
        """放入货物 - 路由到相应服务"""
        try:
            self.logger.print_debug("PutItem request received")
            self.logger.print_debug(f"Category: {request.category}, Subcategory: {request.subcategory}, Item: {request.item}")
            self.logger.print_debug(f"Client IP: {context.peer()}")
            
            # Route to the appropriate service
            target_service = self._route_request(request)
            service_name = "FoodService" if target_service == self.food_service_stub else "ElectronicsService"
            self.logger.print_debug(f"Routing to {service_name}")
            
            response = target_service.PutItem(request)
            
            self.logger.print_debug(f"Response from {service_name}: success={response.success}, message={response.message}")
            self.logger.print_debug("PutItem completed successfully")
            return response
            
        except grpc.RpcError as e:
            self.logger.print_error(f"PutItem gRPC error: {e}")
            response = warehouse_pb2.PutItemResponse(
                success=False,
                message="Service unavailable"
            )
            return response
        except Exception as e:
            self.logger.print_error(f"PutItem error: {e}")
            response = warehouse_pb2.PutItemResponse(
                success=False,
                message=f"Error: {str(e)}"
            )
            return response
    
    def UpdateItem(self, request, context):
        """更新货物 - 路由到相应服务"""
        try:
            self.logger.print_debug("UpdateItem request received")
            self.logger.print_debug(f"Category: {request.category}, Subcategory: {request.subcategory}, Item: {request.item}")
            self.logger.print_debug(f"Client IP: {context.peer()}")
            
            # Route to the appropriate service
            target_service = self._route_request(request)
            service_name = "FoodService" if target_service == self.food_service_stub else "ElectronicsService"
            self.logger.print_debug(f"Routing to {service_name}")
            
            response = target_service.UpdateItem(request)
            
            self.logger.print_debug(f"Response from {service_name}: success={response.success}, message={response.message}")
            self.logger.print_debug("UpdateItem completed successfully")
            return response
            
        except grpc.RpcError as e:
            self.logger.print_error(f"UpdateItem gRPC error: {e}")
            response = warehouse_pb2.UpdateItemResponse(
                success=False,
                message="Service unavailable"
            )
            return response
        except Exception as e:
            self.logger.print_error(f"UpdateItem error: {e}")
            response = warehouse_pb2.UpdateItemResponse(
                success=False,
                message=f"Error: {str(e)}"
            )
            return response
    
    def ListItems(self, request, context):
        """查询当前仓库 - 路由到相应服务"""
        try:
            self.logger.print_debug("ListItems request received")
            self.logger.print_debug(f"Category: {request.category}, Subcategory: {request.subcategory}")
            self.logger.print_debug(f"Client IP: {context.peer()}")
            
            # Route to the appropriate service
            target_service = self._route_request(request)
            service_name = "FoodService" if target_service == self.food_service_stub else "ElectronicsService"
            self.logger.print_debug(f"Routing to {service_name}")
            
            response = target_service.ListItems(request)
            
            self.logger.print_debug(f"Response from {service_name}: {len(response.items)} items")
            for i, item in enumerate(response.items):
                self.logger.print_debug(f"Item {i+1}: {item}")
            self.logger.print_debug("ListItems completed successfully")
            return response
            
        except grpc.RpcError as e:
            self.logger.print_error(f"ListItems gRPC error: {e}")
            response = warehouse_pb2.ListItemsResponse(items=[])
            return response
        except Exception as e:
            self.logger.print_error(f"ListItems error: {e}")
            response = warehouse_pb2.ListItemsResponse(items=[])
            return response
    
    def ConfigureLogging(self, request, context):
        """配置日志记录状态"""
        try:
            self.logging_enabled = request.enable_logging
            status = "enabled" if self.logging_enabled else "disabled"
            self.logger.print_info(f"Logging has been {status}")
            
            return warehouse_pb2.ConfigureLoggingResponse(
                success=True,
                message=f"Logging has been {status}"
            )
        except Exception as e:
            self.logger.print_error(f"Failed to configure logging: {e}")
            return warehouse_pb2.ConfigureLoggingResponse(
                success=False,
                message=f"Failed to configure logging: {str(e)}"
            )
    
    def close(self):
        """关闭连接"""
        if self.food_service_channel:
            self.food_service_channel.close()
        if self.electronics_service_channel:
            self.electronics_service_channel.close()


def run_api_gateway(port=50050):
    """运行API Gateway"""
    logger = get_logger('APIGateway')
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    api_gateway = APIGateway()
    warehouse_pb2_grpc.add_OrderServiceServicer_to_server(api_gateway, server)
    server.add_insecure_port(f'[::]:{port}')
    server.start()
    
    logger.print_success(f"API Gateway started on port {port}")
    logger.print_info("Ready to accept client requests")
    
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logger.print_warning("Stopping API Gateway...")
        api_gateway.close()
        server.stop(0)


if __name__ == "__main__":
    run_api_gateway()
