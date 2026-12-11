/*
 * Tencent is pleased to support the open source community by making polaris-java available.
 *
 * Copyright (C) 2021 Tencent. All rights reserved.
 *
 * Licensed under the BSD 3-Clause License (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://opensource.org/licenses/BSD-3-Clause
 *
 * Unless required by applicable law or agreed to in writing, software distributed
 * under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR
 * CONDITIONS OF ANY KIND, either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.
 */

package com.tencent.polaris.plugins.connector.grpc;

import com.google.protobuf.StringValue;
import com.google.protobuf.UInt32Value;
import com.tencent.polaris.api.config.global.ClusterType;
import com.tencent.polaris.api.exception.ErrorCode;
import com.tencent.polaris.api.exception.ServerCodes;
import com.tencent.polaris.api.plugin.server.EventHandler;
import com.tencent.polaris.api.plugin.server.ServerEvent;
import com.tencent.polaris.api.plugin.server.ServiceEventHandler;
import com.tencent.polaris.api.pojo.RegistryCacheValue;
import com.tencent.polaris.api.pojo.ServiceEventKey;
import com.tencent.polaris.api.pojo.ServiceKey;
import com.tencent.polaris.factory.config.global.ServerConnectorConfigImpl;
import com.tencent.polaris.plugins.connector.common.ServiceUpdateTask;
import com.tencent.polaris.plugins.connector.common.constant.ServiceUpdateTaskConstant;
import com.tencent.polaris.specification.api.v1.service.manage.ResponseProto;
import com.tencent.polaris.specification.api.v1.service.manage.ServiceProto;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import junit.framework.TestCase;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

@RunWith(MockitoJUnitRunner.class)
public class SpecStreamClientTest extends TestCase {

    @Test
    public void testNormalPendingTask() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        // 每秒处理
        SpecStreamClient mockClient = new SpecStreamClient(1000);
        mockClient.putPendingTask(MockServiceUpdateTask.build(new ServiceKey("mock_namespace", "mock_service"), (task, label) -> {
            System.out.println(task.getTaskStatus() + " " + label);
            Assert.assertEquals(ServiceUpdateTaskConstant.Status.READY, task.getTaskStatus());
            Assert.assertEquals("normal", label);
            latch.countDown();
        }));

        mockClient.onNext(ResponseProto.DiscoverResponse.newBuilder()
                .setService(ServiceProto.Service.newBuilder()
                        .setName(StringValue.newBuilder().setValue("mock_service").build())
                        .setNamespace(StringValue.newBuilder().setValue("mock_namespace").build())
                        .build())
                .setType(ResponseProto.DiscoverResponse.DiscoverResponseType.INSTANCE)
                .build());

        latch.await();
    }

    @Test
    public void testAbNormalPendingTask() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        // 每秒处理
        SpecStreamClient mockClient = new SpecStreamClient(1000);
        mockClient.putPendingTask(MockServiceUpdateTask.build(new ServiceKey("mock_namespace", "mock_service"), (task, label) -> {
            System.out.println(task.getTaskStatus() + " " + label);
            Assert.assertEquals(ServiceUpdateTaskConstant.Status.RUNNING, task.getTaskStatus());
            Assert.assertEquals("retry", label);
            latch.countDown();
        }));

        // 等待 10s 中
        TimeUnit.SECONDS.sleep(10);
        mockClient.onNext(ResponseProto.DiscoverResponse.newBuilder()
                .setService(ServiceProto.Service.newBuilder()
                        .setName(StringValue.newBuilder().setValue("mock_service").build())
                        .setNamespace(StringValue.newBuilder().setValue("mock_namespace").build())
                        .build())
                .setType(ResponseProto.DiscoverResponse.DiscoverResponseType.INSTANCE)
                .build());

        latch.await();
    }

    @Test
    public void testBuiltinErrorResponseSwitchesConnectionAndRetriesFirstTask() {
        ServiceKey discoverKey = new ServiceKey("Polaris", "polaris.discover");
        AtomicReference<String> action = new AtomicReference<>();
        AtomicReference<ServerEvent> receivedEvent = new AtomicReference<>();
        MockServiceUpdateTask task = MockServiceUpdateTask.build(discoverKey, ClusterType.BUILTIN_CLUSTER,
                (t, label) -> action.set(label), receivedEvent::set);

        Connection connection = mockConnection(ClusterType.BUILTIN_CLUSTER);
        SpecStreamClient client = new SpecStreamClient(new ServerConnectorConfigImpl(), connection, 100000L, task);
        try {
            client.onNext(buildDiscoverResponse(discoverKey, 403001, "server limit the ip access"));

            Assert.assertEquals("retry", action.get());
            Assert.assertEquals(ServiceUpdateTaskConstant.Type.FIRST, task.getTaskType());
            Assert.assertEquals(ClusterType.BUILTIN_CLUSTER, task.getTargetClusterType());
            Assert.assertNotNull(receivedEvent.get());
            Assert.assertNotNull(receivedEvent.get().getError());
            Mockito.verify(connection).release(GrpcUtil.OP_KEY_DISCOVER);
            Mockito.verify(connection).reportFail(ErrorCode.REQUEST_LIMIT);
        } finally {
            client.closeStream(false);
        }
    }

    @Test
    public void testBuiltinSuccessResponsePromotesTask() {
        ServiceKey discoverKey = new ServiceKey("Polaris", "polaris.discover");
        AtomicReference<String> action = new AtomicReference<>();
        AtomicReference<ServerEvent> receivedEvent = new AtomicReference<>();
        MockServiceUpdateTask task = MockServiceUpdateTask.build(discoverKey, ClusterType.BUILTIN_CLUSTER,
                (t, label) -> action.set(label), receivedEvent::set);

        Connection connection = mockConnection(ClusterType.BUILTIN_CLUSTER);
        SpecStreamClient client = new SpecStreamClient(new ServerConnectorConfigImpl(), connection, 100000L, task);
        try {
            client.onNext(buildDiscoverResponse(discoverKey, ServerCodes.EXECUTE_SUCCESS, "execute success"));

            Assert.assertEquals("normal", action.get());
            Assert.assertNotNull(receivedEvent.get());
            Assert.assertNull(receivedEvent.get().getError());
            Mockito.verify(connection, Mockito.never()).reportFail(ArgumentMatchers.any(ErrorCode.class));
        } finally {
            client.closeStream(false);
        }
    }

    @Test
    public void testDiscoverClusterUserErrorDoesNotTriggerExceptionCallback() {
        ServiceKey bizKey = new ServiceKey("Test", "business-service");
        AtomicReference<String> action = new AtomicReference<>();
        MockServiceUpdateTask task = MockServiceUpdateTask.build(bizKey, ClusterType.SERVICE_DISCOVER_CLUSTER,
                (t, label) -> action.set(label), event -> {
                });

        Connection connection = mockConnection(ClusterType.SERVICE_DISCOVER_CLUSTER);
        SpecStreamClient client = new SpecStreamClient(new ServerConnectorConfigImpl(), connection, 100000L, task);
        try {
            client.onNext(buildDiscoverResponse(bizKey, 403001, "server limit the ip access"));

            Assert.assertEquals("normal", action.get());
            Mockito.verify(connection, Mockito.never()).reportFail(ArgumentMatchers.any(ErrorCode.class));
        } finally {
            client.closeStream(false);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private Connection mockConnection(ClusterType clusterType) {
        Connection connection = Mockito.mock(Connection.class);
        ManagedChannel channel = Mockito.mock(ManagedChannel.class);
        ClientCall clientCall = Mockito.mock(ClientCall.class);
        Connection.ConnID connID = new Connection.ConnID(new ServiceKey("Polaris", "polaris.discover"),
                clusterType, "127.0.0.1", 8091, "grpc");
        Mockito.when(connection.getConnID()).thenReturn(connID);
        Mockito.when(connection.getChannel()).thenReturn(channel);
        Mockito.when(channel.newCall(ArgumentMatchers.any(MethodDescriptor.class),
                ArgumentMatchers.any(CallOptions.class))).thenReturn(clientCall);
        return connection;
    }

    private ResponseProto.DiscoverResponse buildDiscoverResponse(ServiceKey serviceKey, int code, String info) {
        return ResponseProto.DiscoverResponse.newBuilder()
                .setCode(UInt32Value.newBuilder().setValue(code).build())
                .setInfo(StringValue.newBuilder().setValue(info).build())
                .setService(ServiceProto.Service.newBuilder()
                        .setName(StringValue.newBuilder().setValue(serviceKey.getService()).build())
                        .setNamespace(StringValue.newBuilder().setValue(serviceKey.getNamespace()).build())
                        .build())
                .setType(ResponseProto.DiscoverResponse.DiscoverResponseType.INSTANCE)
                .build();
    }

    private static final class MockServiceUpdateTask extends ServiceUpdateTask {

        private final BiConsumer<MockServiceUpdateTask, String> consumer;
        private final Consumer<ServerEvent> eventConsumer;

        public static MockServiceUpdateTask build(ServiceKey serviceKey, BiConsumer<MockServiceUpdateTask, String> consumer) {
            return build(serviceKey, ClusterType.BUILTIN_CLUSTER, consumer, event -> {
            });
        }

        public static MockServiceUpdateTask build(ServiceKey serviceKey, ClusterType targetCluster,
                                                  BiConsumer<MockServiceUpdateTask, String> consumer,
                                                  Consumer<ServerEvent> eventConsumer) {
            ServiceEventHandler handler = new ServiceEventHandler(new ServiceEventKey(serviceKey, ServiceEventKey.EventType.INSTANCE), new EventHandler() {
                @Override
                public boolean onEventUpdate(ServerEvent event) {
                    return false;
                }

                @Override
                public String getRevision() {
                    return "" + System.currentTimeMillis();
                }

                @Override
                public RegistryCacheValue getValue() {
                    return null;
                }
            });
            handler.setTargetCluster(targetCluster);
            handler.setRefreshInterval(2000);
            handler.setLastUpdateTimeMs(System.currentTimeMillis());
            MockServiceUpdateTask task = new MockServiceUpdateTask(handler, consumer, eventConsumer);
            task.setStatus(ServiceUpdateTaskConstant.Status.READY, ServiceUpdateTaskConstant.Status.RUNNING);
            return task;
        }

        public MockServiceUpdateTask(ServiceEventHandler handler, BiConsumer<MockServiceUpdateTask, String> consumer,
                                     Consumer<ServerEvent> eventConsumer) {
            super(handler, null);
            this.consumer = consumer;
            this.eventConsumer = eventConsumer;
        }

        @Override
        public void execute() {

        }

        @Override
        protected void handle(Throwable throwable) {

        }

        @Override
        public void addUpdateTaskSet() {
            consumer.accept(this, "normal");
        }

        @Override
        public boolean notifyServerEvent(ServerEvent serverEvent) {
            setStatus(ServiceUpdateTaskConstant.Status.RUNNING, ServiceUpdateTaskConstant.Status.READY);
            eventConsumer.accept(serverEvent);
            return false;
        }

        @Override
        public void retry() {
            consumer.accept(this, "retry");
        }
    }
}