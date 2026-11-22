/*
 * Copyright 2021 Hazelcast Inc.
 *
 * Licensed under the Hazelcast Community License (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://hazelcast.com/hazelcast-community-license
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.hazelcast.jet.sql.impl.connector.file;

import com.hazelcast.security.permission.ConnectorPermission;
import org.junit.Test;

import static com.hazelcast.security.permission.ActionConstants.ACTION_READ;
import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;

public class FileSqlConnectorTest {

    @Test
    public void test_permissionsForResolve_requireFileReadOnPath() {
        FileSqlConnector connector = new FileSqlConnector();

        assertThat(connector.permissionsForResolve(singletonMap(FileSqlConnector.OPTION_PATH, "/data/dir"), null))
                .isEqualTo(singletonList(ConnectorPermission.file("/data/dir", ACTION_READ)));
    }
}
