/*
 * Copyright (c) 2008-2020, Hazelcast, Inc. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.hazelcast.client.impl.protocol.task.executorservice;

import com.hazelcast.client.impl.ClientEndpoint;
import com.hazelcast.client.impl.ClientEndpointManager;
import com.hazelcast.client.impl.ClientEngine;
import com.hazelcast.client.impl.protocol.ClientMessage;
import com.hazelcast.client.impl.protocol.codec.ExecutorServiceCancelOnAddressCodec;
import com.hazelcast.client.impl.protocol.codec.ExecutorServiceCancelOnPartitionCodec;
import com.hazelcast.client.impl.protocol.codec.ExecutorServiceIsShutdownCodec;
import com.hazelcast.client.impl.protocol.codec.ExecutorServiceShutdownCodec;
import com.hazelcast.client.impl.protocol.codec.ExecutorServiceSubmitToAddressCodec;
import com.hazelcast.client.impl.protocol.codec.ExecutorServiceSubmitToPartitionCodec;
import com.hazelcast.client.impl.protocol.task.AbstractMessageTask;
import com.hazelcast.executor.impl.DistributedExecutorService;
import com.hazelcast.instance.Node;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.logging.Logger;
import com.hazelcast.nio.Address;
import com.hazelcast.nio.Connection;
import com.hazelcast.nio.serialization.Data;
import com.hazelcast.security.permission.ExecutorServicePermission;
import com.hazelcast.spi.impl.NodeEngineImpl;
import com.hazelcast.test.HazelcastSerialClassRunner;
import com.hazelcast.test.annotation.QuickTest;
import org.junit.Before;
import org.junit.Test;
import org.junit.experimental.categories.Category;
import org.junit.runner.RunWith;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.security.Permission;
import java.util.UUID;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@RunWith(HazelcastSerialClassRunner.class)
@Category(QuickTest.class)
public class ExecutorServiceMessageTaskPermissionTest {

    private static final String NAME = "executor";
    // literal of ExecutorServicePermission.EMPTY_EXECUTOR_NAME, so the test also compiles with the fix reverted
    private static final String EMPTY_EXECUTOR_NAME = "<EMPTY>";

    private final String knownTask = UUID.randomUUID().toString();
    private final String unknownTask = UUID.randomUUID().toString();
    private Node node;
    private Connection connection;
    private Data callable;
    private Address address;

    @Before
    public void setup() throws Exception {
        node = mock(Node.class);
        connection = mock(Connection.class);
        ClientEngine clientEngine = mock(ClientEngine.class);
        ClientEndpointManager endpointManager = mock(ClientEndpointManager.class);
        NodeEngineImpl nodeEngine = mock(NodeEngineImpl.class);
        DistributedExecutorService executorService = mock(DistributedExecutorService.class);

        setNodeField("clientEngine", clientEngine);
        setNodeField("nodeEngine", nodeEngine);
        when(node.getLogger(any(Class.class))).thenReturn(Logger.getLogger(getClass()));
        when(clientEngine.getEndpointManager()).thenReturn(endpointManager);
        when(endpointManager.getEndpoint(connection)).thenReturn(mock(ClientEndpoint.class));
        when(nodeEngine.getService(DistributedExecutorService.SERVICE_NAME)).thenReturn(executorService);
        when(executorService.getName(knownTask)).thenReturn(NAME);

        callable = new DefaultSerializationServiceBuilder().build().toData("task");
        address = new Address("127.0.0.1", 5701);
    }

    @Test
    public void shutdown_requiresModify() {
        ExecutorServiceShutdownMessageTask task = new ExecutorServiceShutdownMessageTask(
                forDecode(ExecutorServiceShutdownCodec.encodeRequest(NAME)), node, connection);
        decodeParameters(task);

        assertPermission(task.getRequiredPermission(), NAME, "modify");
        assertEquals(NAME, task.getDistributedObjectName());
    }

    @Test
    public void isShutdown_requiresRead() {
        ExecutorServiceIsShutdownMessageTask task = new ExecutorServiceIsShutdownMessageTask(
                forDecode(ExecutorServiceIsShutdownCodec.encodeRequest(NAME)), node, connection);
        decodeParameters(task);

        assertPermission(task.getRequiredPermission(), NAME, "read");
        assertEquals(NAME, task.getDistributedObjectName());
    }

    @Test
    public void submitToPartition_requiresModify() {
        ExecutorServiceSubmitToPartitionMessageTask task = new ExecutorServiceSubmitToPartitionMessageTask(
                forDecode(ExecutorServiceSubmitToPartitionCodec.encodeRequest(NAME, knownTask, callable, 1)),
                node, connection);
        decodeParameters(task);

        assertPermission(task.getRequiredPermission(), NAME, "modify");
    }

    @Test
    public void submitToAddress_requiresModify() {
        ExecutorServiceSubmitToAddressMessageTask task = new ExecutorServiceSubmitToAddressMessageTask(
                forDecode(ExecutorServiceSubmitToAddressCodec.encodeRequest(NAME, knownTask, callable, address)),
                node, connection);
        decodeParameters(task);

        assertPermission(task.getRequiredPermission(), NAME, "modify");
    }

    @Test
    public void cancelOnPartition_requiresModify() {
        ExecutorServiceCancelOnPartitionMessageTask task = cancelOnPartition(knownTask);

        assertPermission(task.getRequiredPermission(), NAME, "modify");
        assertEquals(NAME, task.getDistributedObjectName());
    }

    @Test
    public void cancelOnPartition_unknownTask_requiresModifyOnEmptyName() {
        ExecutorServiceCancelOnPartitionMessageTask task = cancelOnPartition(unknownTask);

        assertPermission(task.getRequiredPermission(), EMPTY_EXECUTOR_NAME, "modify");
    }

    @Test
    public void cancelOnAddress_requiresModify() {
        ExecutorServiceCancelOnAddressMessageTask task = cancelOnAddress(knownTask);

        assertPermission(task.getRequiredPermission(), NAME, "modify");
        assertEquals(NAME, task.getDistributedObjectName());
    }

    @Test
    public void cancelOnAddress_unknownTask_requiresModifyOnEmptyName() {
        ExecutorServiceCancelOnAddressMessageTask task = cancelOnAddress(unknownTask);

        assertPermission(task.getRequiredPermission(), EMPTY_EXECUTOR_NAME, "modify");
    }

    private ExecutorServiceCancelOnPartitionMessageTask cancelOnPartition(String uuid) {
        ClientMessage message = forDecode(ExecutorServiceCancelOnPartitionCodec.encodeRequest(uuid, 1, true));
        ExecutorServiceCancelOnPartitionMessageTask task
                = new ExecutorServiceCancelOnPartitionMessageTask(message, node, connection);
        decodeParameters(task);
        return task;
    }

    private ExecutorServiceCancelOnAddressMessageTask cancelOnAddress(String uuid) {
        ClientMessage message = forDecode(ExecutorServiceCancelOnAddressCodec.encodeRequest(uuid, address, true));
        ExecutorServiceCancelOnAddressMessageTask task
                = new ExecutorServiceCancelOnAddressMessageTask(message, node, connection);
        decodeParameters(task);
        return task;
    }

    private void setNodeField(String name, Object value) throws Exception {
        Field field = Node.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(node, value);
    }

    private static ClientMessage forDecode(ClientMessage encoded) {
        return ClientMessage.createForDecode(encoded.buffer(), 0);
    }

    private static void assertPermission(Permission required, String name, String action) {
        assertEquals(new ExecutorServicePermission(name, action), required);
        assertTrue(new ExecutorServicePermission(name, action).implies(required));
        assertFalse(new ExecutorServicePermission(name, "create", "destroy").implies(required));
    }

    private static void decodeParameters(AbstractMessageTask<?> task) {
        try {
            Field message = AbstractMessageTask.class.getDeclaredField("clientMessage");
            Field parameters = AbstractMessageTask.class.getDeclaredField("parameters");
            Method decode = task.getClass().getDeclaredMethod("decodeClientMessage", ClientMessage.class);
            message.setAccessible(true);
            parameters.setAccessible(true);
            decode.setAccessible(true);
            parameters.set(task, decode.invoke(task, message.get(task)));
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}
