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
package com.hazelcast.client.impl.protocol.task.executorservice.durable;

import com.hazelcast.client.impl.ClientEndpoint;
import com.hazelcast.client.impl.ClientEndpointManager;
import com.hazelcast.client.impl.ClientEngine;
import com.hazelcast.client.impl.protocol.ClientMessage;
import com.hazelcast.client.impl.protocol.codec.DurableExecutorDisposeResultCodec;
import com.hazelcast.client.impl.protocol.codec.DurableExecutorIsShutdownCodec;
import com.hazelcast.client.impl.protocol.codec.DurableExecutorRetrieveAndDisposeResultCodec;
import com.hazelcast.client.impl.protocol.codec.DurableExecutorRetrieveResultCodec;
import com.hazelcast.client.impl.protocol.codec.DurableExecutorShutdownCodec;
import com.hazelcast.client.impl.protocol.codec.DurableExecutorSubmitToPartitionCodec;
import com.hazelcast.client.impl.protocol.task.AbstractMessageTask;
import com.hazelcast.instance.Node;
import com.hazelcast.internal.serialization.impl.DefaultSerializationServiceBuilder;
import com.hazelcast.logging.Logger;
import com.hazelcast.nio.Connection;
import com.hazelcast.security.permission.DurableExecutorServicePermission;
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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@RunWith(HazelcastSerialClassRunner.class)
@Category(QuickTest.class)
public class DurableExecutorMessageTaskPermissionTest {

    private static final String NAME = "durable";

    private Node node;
    private Connection connection;

    @Before
    public void setup() throws Exception {
        node = mock(Node.class);
        connection = mock(Connection.class);
        ClientEngine clientEngine = mock(ClientEngine.class);
        ClientEndpointManager endpointManager = mock(ClientEndpointManager.class);

        setNodeField("clientEngine", clientEngine);
        setNodeField("nodeEngine", mock(NodeEngineImpl.class));
        when(node.getLogger(any(Class.class))).thenReturn(Logger.getLogger(getClass()));
        when(clientEngine.getEndpointManager()).thenReturn(endpointManager);
        when(endpointManager.getEndpoint(connection)).thenReturn(mock(ClientEndpoint.class));
    }

    @Test
    public void shutdown_requiresModify() {
        DurableExecutorShutdownMessageTask task = new DurableExecutorShutdownMessageTask(
                forDecode(DurableExecutorShutdownCodec.encodeRequest(NAME)), node, connection);
        decodeParameters(task);

        assertPermission(task.getRequiredPermission(), "modify");
    }

    @Test
    public void isShutdown_requiresRead() {
        DurableExecutorIsShutdownMessageTask task = new DurableExecutorIsShutdownMessageTask(
                forDecode(DurableExecutorIsShutdownCodec.encodeRequest(NAME)), node, connection);
        decodeParameters(task);

        assertPermission(task.getRequiredPermission(), "read");
    }

    @Test
    public void submitToPartition_requiresModify() {
        DurableExecutorSubmitToPartitionMessageTask task = new DurableExecutorSubmitToPartitionMessageTask(
                forDecode(DurableExecutorSubmitToPartitionCodec.encodeRequest(NAME,
                        new DefaultSerializationServiceBuilder().build().toData("task"))), node, connection);
        decodeParameters(task);

        assertPermission(task.getRequiredPermission(), "modify");
    }

    @Test
    public void disposeResult_requiresModify() {
        DurableExecutorDisposeResultMessageTask task = new DurableExecutorDisposeResultMessageTask(
                forDecode(DurableExecutorDisposeResultCodec.encodeRequest(NAME, 1)), node, connection);
        decodeParameters(task);

        assertPermission(task.getRequiredPermission(), "modify");
    }

    @Test
    public void retrieveResult_requiresRead() {
        DurableExecutorRetrieveResultMessageTask task = new DurableExecutorRetrieveResultMessageTask(
                forDecode(DurableExecutorRetrieveResultCodec.encodeRequest(NAME, 1)), node, connection);
        decodeParameters(task);

        assertPermission(task.getRequiredPermission(), "read");
    }

    @Test
    public void retrieveAndDisposeResult_requiresReadAndModify() {
        DurableExecutorRetrieveAndDisposeResultMessageTask task = new DurableExecutorRetrieveAndDisposeResultMessageTask(
                forDecode(DurableExecutorRetrieveAndDisposeResultCodec.encodeRequest(NAME, 1)), node, connection);
        decodeParameters(task);

        Permission required = task.getRequiredPermission();
        assertEquals(new DurableExecutorServicePermission(NAME, "read", "modify"), required);
        assertFalse(new DurableExecutorServicePermission(NAME, "read").implies(required));
        assertFalse(new DurableExecutorServicePermission(NAME, "modify").implies(required));
        assertTrue(new DurableExecutorServicePermission(NAME, "read", "modify").implies(required));
    }

    private void setNodeField(String name, Object value) throws Exception {
        Field field = Node.class.getDeclaredField(name);
        field.setAccessible(true);
        field.set(node, value);
    }

    private static ClientMessage forDecode(ClientMessage encoded) {
        return ClientMessage.createForDecode(encoded.buffer(), 0);
    }

    private static void assertPermission(Permission required, String action) {
        assertEquals(new DurableExecutorServicePermission(NAME, action), required);
        assertTrue(new DurableExecutorServicePermission(NAME, action).implies(required));
        assertFalse(new DurableExecutorServicePermission(NAME, "create", "destroy").implies(required));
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
