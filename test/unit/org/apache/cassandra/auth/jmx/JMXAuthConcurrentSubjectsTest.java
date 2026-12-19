/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.auth.jmx;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.net.BindException;
import java.net.InetAddress;
import java.nio.file.Paths;
import java.rmi.server.ExportException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import javax.management.JMX;
import javax.management.MBeanServerConnection;
import javax.management.MBeanServerDelegate;
import javax.management.MBeanServerNotification;
import javax.management.Notification;
import javax.management.NotificationBroadcasterSupport;
import javax.management.NotificationListener;
import javax.management.ObjectName;
import javax.management.remote.JMXConnector;
import javax.management.remote.JMXConnectorServer;
import javax.security.auth.Subject;
import javax.security.auth.callback.Callback;
import javax.security.auth.callback.CallbackHandler;
import javax.security.auth.callback.NameCallback;
import javax.security.auth.callback.PasswordCallback;
import javax.security.auth.login.LoginException;
import javax.security.auth.spi.LoginModule;

import com.google.common.collect.ImmutableSet;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.audit.AuditLogEntry;
import org.apache.cassandra.audit.AuditLogEntryType;
import org.apache.cassandra.audit.AuditLogManager;
import org.apache.cassandra.audit.AuditLogOptions;
import org.apache.cassandra.audit.InMemoryAuditLogger;
import org.apache.cassandra.auth.AuthenticatedUser;
import org.apache.cassandra.auth.CassandraPrincipal;
import org.apache.cassandra.auth.IAuthorizer;
import org.apache.cassandra.auth.JMXResource;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.auth.RoleResource;
import org.apache.cassandra.auth.StubAuthorizer;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.EncryptionOptions;
import org.apache.cassandra.config.JMXServerOptions;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStoreMBean;
import org.apache.cassandra.utils.JMXServerUtils;
import org.apache.cassandra.utils.Pair;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * JMX authorization and audit logging use the Subject of the connection making each call.
 */
public class JMXAuthConcurrentSubjectsTest extends CQLTester
{
    private static final int CALLS = 50;
    private static final String ALLOWED = "allowed_role";
    private static final String DENIED = "denied_role";

    private static JMXConnectorServer jmxServer;
    private static int port;
    private static IAuthorizer originalAuthorizer;
    private static int originalPermissionsValidity;
    private static AuditLogOptions originalAuditLogOptions;

    @BeforeClass
    public static void setupClass() throws Exception
    {
        originalAuthorizer = DatabaseDescriptor.getAuthorizer();
        originalPermissionsValidity = DatabaseDescriptor.getPermissionsValidity();
        originalAuditLogOptions = DatabaseDescriptor.getAuditLoggingOptions();

        DatabaseDescriptor.setAuthorizer(new StubAuthorizer());
        DatabaseDescriptor.setPermissionsValidity(0);

        AbstractJMXAuthTest.setupAuditLogging();

        String config = Paths.get(ClassLoader.getSystemResource("auth/cassandra-test-jaas.conf").toURI()).toString();
        // another process can take the allocated port before the registry binds it
        for (int attempt = 1; jmxServer == null; attempt++)
        {
            port = getAutomaticallyAllocatedPort(InetAddress.getLoopbackAddress());
            JMXServerOptions options = new JMXServerOptions(true, false, port, 0, true,
                                                            new EncryptionOptions.ClientEncryptionOptions(), "MultiRoleLogin",
                                                            config, null, null,
                                                            AbstractJMXAuthTest.NoSuperUserAuthorizationProxy.class.getName());
            options.jmx_encryption_options.applyConfig();
            try
            {
                jmxServer = JMXServerUtils.createJMXServer(options, "localhost");
            }
            catch (ExportException e)
            {
                if (attempt == 3 || !(e.getCause() instanceof BindException))
                    throw e;
            }
        }
    }

    @AfterClass
    public static void tearDownJmx() throws Exception
    {
        try
        {
            if (jmxServer != null)
                jmxServer.stop();
        }
        finally
        {
            AuditLogManager.instance.disableAuditLog();
            DatabaseDescriptor.setAuditLoggingOptions(originalAuditLogOptions);
            DatabaseDescriptor.setPermissionsValidity(originalPermissionsValidity);
            DatabaseDescriptor.setAuthorizer(originalAuthorizer);
        }
    }

    @Test
    public void testConcurrentConnectionsUseTheirOwnSubject() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        JMXResource tableMBean = JMXResource.mbean(String.format("org.apache.cassandra.db:type=Tables,keyspace=%s,table=%s", KEYSPACE, table));
        DatabaseDescriptor.getAuthorizer().grant(AuthenticatedUser.SYSTEM_USER, ImmutableSet.of(Permission.SELECT),
                                                 tableMBean, RoleResource.role(ALLOWED));
        AuditLogManager.instance.enable(DatabaseDescriptor.getAuditLoggingOptions());
        ((InMemoryAuditLogger) AuditLogManager.instance.getLogger()).internalQueue().clear();

        ObjectName name = ObjectName.getInstance(tableMBean.getObjectName());
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try (JMXConnector allowed = connect(ALLOWED); JMXConnector denied = connect(DENIED))
        {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> calls = new ArrayList<>();
            for (Pair<String, JMXConnector> connection : Arrays.asList(Pair.create(ALLOWED, allowed), Pair.create(DENIED, denied)))
            {
                String role = connection.left;
                ColumnFamilyStoreMBean proxy = JMX.newMBeanProxy(connection.right.getMBeanServerConnection(), name,
                                                                 ColumnFamilyStoreMBean.class);
                calls.add(executor.submit(() -> {
                    start.await();
                    for (int i = 0; i < CALLS; i++)
                    {
                        try
                        {
                            assertEquals(table, proxy.getTableName());
                            assertEquals(ALLOWED, role);
                        }
                        catch (SecurityException e)
                        {
                            assertEquals(DENIED, role);
                        }
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> call : calls)
                call.get(1, TimeUnit.MINUTES);
        }
        finally
        {
            executor.shutdownNow();
        }

        int allowedCalls = 0;
        int deniedCalls = 0;
        for (AuditLogEntry entry : ((InMemoryAuditLogger) AuditLogManager.instance.getLogger()).internalQueue())
        {
            if (entry.getType() != AuditLogEntryType.JMX || !entry.getOperation().contains("getAttribute"))
                continue;
            if (entry.getOperation().startsWith("JMX FAILURE"))
            {
                assertTrue(entry.getUser(), entry.getUser().contains(DENIED));
                deniedCalls++;
            }
            else
            {
                assertTrue(entry.getUser(), entry.getUser().contains(ALLOWED));
                allowedCalls++;
            }
        }
        assertEquals(CALLS, allowedCalls);
        assertEquals(CALLS, deniedCalls);
    }

    @Test
    public void testFirstNotificationSubscriberIsNotSuperuser() throws Throwable
    {
        ObjectName name = new ObjectName("org.apache.cassandra.test:type=Notifier");
        Notifier notifier = new Notifier();
        ManagementFactory.getPlatformMBeanServer().registerMBean(notifier, name);
        try
        {
            // without DESCRIBE on the MBeanServerDelegate, which the client also subscribes to
            grant(ALLOWED, name);
            BlockingQueue<Notification> received = new LinkedBlockingQueue<>();
            NotificationListener listener = (notification, handback) -> received.add(notification);
            try (JMXConnector connector = connect(ALLOWED))
            {
                MBeanServerConnection connection = connector.getMBeanServerConnection();
                connection.addNotificationListener(name, listener, null, null);
                notifier.sendNotification(new Notification("test", name, 1));
                Notification notification = received.poll(1, TimeUnit.MINUTES);
                assertNotNull(notification);
                assertEquals("test", notification.getType());
                connection.removeNotificationListener(name, listener);
            }
        }
        finally
        {
            ManagementFactory.getPlatformMBeanServer().unregisterMBean(name);
        }
    }

    @Test
    public void testNotificationsStopWhenDescribeIsRevoked() throws Throwable
    {
        String role = "revoked_role";
        ObjectName name = new ObjectName("org.apache.cassandra.test:type=RevokedNotifier");
        ObjectName other = new ObjectName("org.apache.cassandra.test:type=OtherNotifier");
        Notifier notifier = new Notifier();
        Notifier otherNotifier = new Notifier();
        ManagementFactory.getPlatformMBeanServer().registerMBean(notifier, name);
        ManagementFactory.getPlatformMBeanServer().registerMBean(otherNotifier, other);
        try
        {
            grant(role, name);
            grant(role, other);
            BlockingQueue<Notification> received = new LinkedBlockingQueue<>();
            try (JMXConnector connector = connect(role))
            {
                MBeanServerConnection connection = connector.getMBeanServerConnection();
                connection.addNotificationListener(name, (notification, handback) -> received.add(notification), null, null);
                connection.addNotificationListener(other, (notification, handback) -> received.add(notification), null, null);
                notifier.sendNotification(new Notification("before", name, 1));
                assertEquals("before", received.poll(1, TimeUnit.MINUTES).getType());

                DatabaseDescriptor.getAuthorizer().revoke(AuthenticatedUser.SYSTEM_USER, ImmutableSet.of(Permission.DESCRIBE),
                                                          JMXResource.mbean(name.getCanonicalName()), RoleResource.role(role));
                notifier.sendNotification(new Notification("revoked", name, 2));
                // delivered after the notification above would have been
                otherNotifier.sendNotification(new Notification("other", other, 3));
                assertEquals("other", received.poll(1, TimeUnit.MINUTES).getType());

                grant(role, name);
                notifier.sendNotification(new Notification("granted", name, 4));
                assertEquals("granted", received.poll(1, TimeUnit.MINUTES).getType());
            }
        }
        finally
        {
            ManagementFactory.getPlatformMBeanServer().unregisterMBean(name);
            ManagementFactory.getPlatformMBeanServer().unregisterMBean(other);
        }
    }

    @Test
    public void testDelegateNotificationsNameOnlyDescribedMBeans() throws Throwable
    {
        String role = "delegate_role";
        ObjectName hidden = new ObjectName("org.apache.cassandra.test:type=HiddenNotifier");
        ObjectName visible = new ObjectName("org.apache.cassandra.test:type=VisibleNotifier");
        grant(role, MBeanServerDelegate.DELEGATE_NAME);
        grant(role, visible);
        BlockingQueue<ObjectName> registered = new LinkedBlockingQueue<>();
        try (JMXConnector connector = connect(role))
        {
            NotificationListener listener = (notification, handback) -> registered.add(((MBeanServerNotification) notification).getMBeanName());
            connector.getMBeanServerConnection().addNotificationListener(MBeanServerDelegate.DELEGATE_NAME, listener, null, null);
            ManagementFactory.getPlatformMBeanServer().registerMBean(new Notifier(), hidden);
            // announced after the registration above would have been
            ManagementFactory.getPlatformMBeanServer().registerMBean(new Notifier(), visible);
            assertEquals(visible, registered.poll(1, TimeUnit.MINUTES));
        }
        finally
        {
            ManagementFactory.getPlatformMBeanServer().unregisterMBean(hidden);
            ManagementFactory.getPlatformMBeanServer().unregisterMBean(visible);
        }
    }

    @Test
    public void testDeserializationLimits() throws Throwable
    {
        assertThatThrownBy(() -> connect(new String[17])).hasStackTraceContaining("REJECTED");

        String role = "array_role";
        ObjectName name = new ObjectName("org.apache.cassandra.test:type=ArrayTaker");
        ManagementFactory.getPlatformMBeanServer().registerMBean(new ArrayTaker(), name);
        try (JMXConnector connector = connect(role))
        {
            DatabaseDescriptor.getAuthorizer().grant(AuthenticatedUser.SYSTEM_USER, ImmutableSet.of(Permission.EXECUTE),
                                                     JMXResource.mbean(name.getCanonicalName()), RoleResource.role(role));
            // after an IOException the client checks the connection with getDefaultDomain
            DatabaseDescriptor.getAuthorizer().grant(AuthenticatedUser.SYSTEM_USER, ImmutableSet.of(Permission.DESCRIBE),
                                                     JMXResource.root(), RoleResource.role(role));
            MBeanServerConnection connection = connector.getMBeanServerConnection();
            String[] signature = { byte[].class.getName() };
            assertEquals(4, connection.invoke(name, "length", new Object[]{ new byte[4] }, signature));
            // the server can close the connection before the client has sent the whole call
            assertThatThrownBy(() -> connection.invoke(name, "length", new Object[]{ new byte[4194305] }, signature))
            .isInstanceOf(IOException.class);
        }
        finally
        {
            ManagementFactory.getPlatformMBeanServer().unregisterMBean(name);
        }
    }

    public interface ArrayTakerMBean
    {
        int length(byte[] bytes);
    }

    public static class ArrayTaker implements ArrayTakerMBean
    {
        public int length(byte[] bytes)
        {
            return bytes.length;
        }
    }

    private static void grant(String role, ObjectName name)
    {
        DatabaseDescriptor.getAuthorizer().grant(AuthenticatedUser.SYSTEM_USER, ImmutableSet.of(Permission.DESCRIBE),
                                                 JMXResource.mbean(name.getCanonicalName()), RoleResource.role(role));
    }

    @Test
    public void testNotificationSubscriptionRequiresDescribe() throws Throwable
    {
        ObjectName name = new ObjectName("org.apache.cassandra.test:type=UndescribedNotifier");
        ManagementFactory.getPlatformMBeanServer().registerMBean(new Notifier(), name);
        AuditLogManager.instance.enable(DatabaseDescriptor.getAuditLoggingOptions());
        Queue<AuditLogEntry> auditLog = ((InMemoryAuditLogger) AuditLogManager.instance.getLogger()).internalQueue();
        auditLog.clear();
        try (JMXConnector connector = connect(DENIED))
        {
            MBeanServerConnection connection = connector.getMBeanServerConnection();
            assertThatThrownBy(() -> connection.addNotificationListener(name, (notification, handback) -> {}, null, null))
            .isInstanceOf(SecurityException.class)
            .hasMessage("Access Denied");
            assertTrue(auditLog.stream().anyMatch(entry -> entry.getOperation().startsWith("JMX FAILURE")
                                                           && entry.getOperation().contains(name.toString())
                                                           && entry.getUser().contains(DENIED)));
        }
        finally
        {
            ManagementFactory.getPlatformMBeanServer().unregisterMBean(name);
        }
    }

    public interface NotifierMBean
    {
    }

    public static class Notifier extends NotificationBroadcasterSupport implements NotifierMBean
    {
    }

    private static JMXConnector connect(String role) throws Exception
    {
        return connect(new String[]{ role, "unused" });
    }

    private static JMXConnector connect(String[] credentials) throws Exception
    {
        return AbstractJMXAuthTest.connect(port, credentials);
    }

    /** Authenticates every login as the role named by the username. */
    public static class UserNameLoginModule implements LoginModule
    {
        private Subject subject;
        private CallbackHandler callbackHandler;
        private CassandraPrincipal principal;

        public void initialize(Subject subject, CallbackHandler callbackHandler, Map<String, ?> sharedState, Map<String, ?> options)
        {
            this.subject = subject;
            this.callbackHandler = callbackHandler;
        }

        public boolean login() throws LoginException
        {
            NameCallback name = new NameCallback("username");
            PasswordCallback password = new PasswordCallback("password", false);
            try
            {
                callbackHandler.handle(new Callback[]{ name, password });
            }
            catch (Exception e)
            {
                throw new LoginException(e.toString());
            }
            principal = new CassandraPrincipal(name.getName());
            return true;
        }

        public boolean commit()
        {
            subject.getPrincipals().add(principal);
            return true;
        }

        public boolean abort()
        {
            return true;
        }

        public boolean logout()
        {
            subject.getPrincipals().remove(principal);
            return true;
        }
    }
}
