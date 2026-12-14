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

package org.apache.cassandra.audit;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.security.AccessControlContext;
import java.security.AccessController;
import java.security.Principal;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.StringJoiner;
import java.util.UUID;

import javax.annotation.Nullable;
import javax.management.MBeanServer;
import javax.management.openmbean.CompositeData;
import javax.management.remote.MBeanServerForwarder;
import javax.security.auth.Subject;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.auth.AuthEvents;
import org.apache.cassandra.auth.ProxyExecution;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.PasswordObfuscator;
import org.apache.cassandra.cql3.QueryEvents;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.db.guardrails.PasswordPolicyGuardrail;
import org.apache.cassandra.exceptions.AuthenticationException;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.exceptions.UnauthorizedException;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JmxInvocationListener;
import org.apache.cassandra.utils.MBeanWrapper;

import static org.apache.cassandra.audit.AuditLogEntryType.JMX;
import static org.apache.cassandra.utils.LocalizeString.toLowerCaseLocalized;

/**
 * Central location for managing the logging of client/user-initated actions (like queries, log in commands, and so on).
 *
 */
public class AuditLogManager implements QueryEvents.Listener, AuthEvents.Listener, AuditLogManagerMBean, JmxInvocationListener
{
    private static final Logger logger = LoggerFactory.getLogger(AuditLogManager.class);

    public static final String MBEAN_NAME = "org.apache.cassandra.db:type=AuditLogManager";
    public static final AuditLogManager instance = new AuditLogManager();

    // auditLogger can write anywhere, as it's pluggable (logback, BinLog, DiagnosticEvents, etc ...)
    private volatile IAuditLogger auditLogger;
    private volatile AuditLogFilter filter;
    private volatile AuditLogOptions auditLogOptions;

    // Only reset in tests
    private MBeanServerForwarder mbsf = createMBeanServerForwarder();

    private AuditLogManager()
    {
        auditLogOptions = DatabaseDescriptor.getAuditLoggingOptions();

        if (auditLogOptions.enabled)
        {
            logger.info("Audit logging is enabled.");
            auditLogger = getAuditLogger(auditLogOptions);
        }
        else
        {
            logger.info("Audit logging is disabled.");
            auditLogger = new NoOpAuditLogger(Collections.emptyMap());
        }

        filter = AuditLogFilter.create(auditLogOptions);
    }

    public void initialize()
    {
        if (DatabaseDescriptor.getAuditLoggingOptions().enabled)
            registerAsListener();

        if (!MBeanWrapper.instance.isRegistered(MBEAN_NAME))
            MBeanWrapper.instance.registerMBean(this, MBEAN_NAME);
    }

    private IAuditLogger getAuditLogger(AuditLogOptions options) throws ConfigurationException
    {
        final ParameterizedClass logger = options.logger;

        if (logger != null && logger.class_name != null)
        {
            return FBUtilities.newAuditLogger(logger.class_name, logger.parameters == null ? Collections.emptyMap() : logger.parameters);
        }

        return new BinAuditLogger(options);
    }

    @VisibleForTesting
    public IAuditLogger getLogger()
    {
        return auditLogger;
    }

    public boolean isEnabled()
    {
        return auditLogger.isEnabled();
    }

    public AuditLogOptions getAuditLogOptions()
    {
        return auditLogger.isEnabled() ? auditLogOptions : DatabaseDescriptor.getAuditLoggingOptions();
    }

    @Override
    public CompositeData getAuditLogOptionsData()
    {
        return AuditLogOptionsCompositeData.toCompositeData(AuditLogManager.instance.getAuditLogOptions());
    }

    /**
     * Logs AudigLogEntry to standard audit logger
     * @param logEntry AuditLogEntry to be logged
     */
    private void log(AuditLogEntry logEntry)
    {
        if (!filter.isFiltered(logEntry))
        {
            auditLogger.log(logEntry);
        }
    }

    private void log(AuditLogEntry logEntry, Exception e)
    {
        log(logEntry, e, null);
    }

    private void log(AuditLogEntry logEntry, Exception e, List<String> queries)
    {
        AuditLogEntry.Builder builder = new AuditLogEntry.Builder(logEntry);

        // a refused proxy attempt never got a proxied state, so take its target (and client IP, if parsed) from the refusal
        if (e instanceof ProxyExecution.ProxyUnauthorizedException)
        {
            ProxyExecution.ProxyUnauthorizedException pe = (ProxyExecution.ProxyUnauthorizedException) e;
            builder.setExecutedAs(pe.target);
            builder.setExecutedAsSource(pe.clientAddress);
        }
        else if (e instanceof ProxyExecution.ProxyInvalidRequestException)
        {
            ProxyExecution.ProxyInvalidRequestException pe = (ProxyExecution.ProxyInvalidRequestException) e;
            builder.setExecutedAs(pe.target);
            if (pe.clientAddress != null)
                builder.setExecutedAsSource(pe.clientAddress);
        }

        if (e instanceof UnauthorizedException)
        {
            builder.setType(AuditLogEntryType.UNAUTHORIZED_ATTEMPT);
        }
        else if (e instanceof AuthenticationException)
        {
            builder.setType(AuditLogEntryType.LOGIN_ERROR);
        }
        else if (logEntry.getType() != JMX)
        {
            builder.setType(AuditLogEntryType.REQUEST_FAILURE);
        }

        builder.appendToOperation(obfuscatePasswordInformation(e, queries));

        log(builder.build());
    }

    /**
     * Disables AuditLog, designed to be invoked only via JMX/ Nodetool, not from anywhere else in the codepath.
     */
    public synchronized void disableAuditLog()
    {
        unregisterAsListener();
        IAuditLogger oldLogger = auditLogger;
        auditLogger = new NoOpAuditLogger(Collections.emptyMap());
        oldLogger.stop();
        logger.info("Audit logging is disabled.");
    }

    /**
     * Enables AuditLog, designed to be invoked only via JMX/ Nodetool, not from anywhere else in the codepath.
     * @param auditLogOptions AuditLogOptions to be used for enabling AuditLog
     * @throws ConfigurationException It can throw configuration exception when provided logger class does not exist in the classpath
     */
    public synchronized void enable(AuditLogOptions auditLogOptions) throws ConfigurationException
    {
        IAuditLogger oldLogger = auditLogger;

        try
        {
            // next, check to see if we're changing the logging implementation; if not, keep the same instance and bail.
            // note: auditLogger should never be null
            if (oldLogger.getClass().getSimpleName().equals(auditLogOptions.logger.class_name))
                return;

            auditLogger = getAuditLogger(auditLogOptions);
            // switch to these audit log options after getAuditLogger() has not thrown
            // otherwise we might stay with new options but with old logger if it failed
            this.auditLogOptions = auditLogOptions;
        }
        finally
        {
            // always reload the filters
            filter = AuditLogFilter.create(auditLogOptions);
            // update options so the changed filters are reflected in options,
            // for example upon nodetool's getauditlog command
            updateAuditLogOptions(this.auditLogOptions, filter);
        }

        // note that we might already be registered here and we rely on the fact that Query/AuthEvents have a Set of listeners
        registerAsListener();

        // ensure oldLogger's stop() is called after we swap it with new logger,
        // otherwise, we might be calling log() on the stopped logger.
        oldLogger.stop();
        logger.info("Audit logging is enabled.");
    }

    private void updateAuditLogOptions(final AuditLogOptions options, final AuditLogFilter filter)
    {
        options.included_keyspaces = String.join(",", filter.includedKeyspaces.asList());
        options.excluded_keyspaces = String.join(",", filter.excludedKeyspaces.asList());
        options.included_categories = String.join(",", filter.includedCategories.asList());
        options.excluded_categories = String.join(",", filter.excludedCategories.asList());
        options.included_users = String.join(",", filter.includedUsers.asList());
        options.excluded_users = String.join(",", filter.excludedUsers.asList());
    }

    private void registerAsListener()
    {
        QueryEvents.instance.registerListener(this);
        AuthEvents.instance.registerListener(this);
    }

    private void unregisterAsListener()
    {
        QueryEvents.instance.unregisterListener(this);
        AuthEvents.instance.unregisterListener(this);
    }

    public void querySuccess(CQLStatement statement, String query, QueryOptions options, QueryState state, long queryTime, Message.Response response)
    {
        AuditLogEntry entry = new AuditLogEntry.Builder(state).setType(statement.getAuditLogContext().auditLogEntryType)
                                                              .setOperation(query)
                                                              .setTimestamp(queryTime)
                                                              .setScope(statement)
                                                              .setKeyspace(state, statement)
                                                              .setOptions(options)
                                                              .build();
        log(entry);
    }

    public void queryFailure(CQLStatement stmt, String query, QueryOptions options, QueryState state, Exception cause)
    {
        AuditLogEntry entry = new AuditLogEntry.Builder(state).setOperation(query)
                                                              .setOptions(options)
                                                              .build();
        log(entry, cause, query == null ? null : ImmutableList.of(query));
    }

    public void executeSuccess(CQLStatement statement, String query, QueryOptions options, QueryState state, long queryTime, Message.Response response)
    {
        AuditLogEntry entry = new AuditLogEntry.Builder(state).setType(statement.getAuditLogContext().auditLogEntryType)
                                                              .setOperation(query)
                                                              .setTimestamp(queryTime)
                                                              .setScope(statement)
                                                              .setKeyspace(state, statement)
                                                              .setOptions(options)
                                                              .build();
        log(entry);
    }

    public void executeFailure(CQLStatement statement, String query, QueryOptions options, QueryState state, Exception cause)
    {
        AuditLogEntry entry;
        if (statement != null)
        {
            entry = new AuditLogEntry.Builder(state).setOperation(query == null ? statement.toString() : query)
                                                                  .setType(statement.getAuditLogContext().auditLogEntryType)
                                                                  .setScope(statement)
                                                                  .setKeyspace(state, statement)
                                                                  .setOptions(options)
                                                                  .build();
        }
        else
        {
            entry = new AuditLogEntry.Builder(state).setOperation(query == null ? "null" : query)
                                                    .setOptions(options)
                                                    .build();
        }
        log(entry, cause, query == null ? null : ImmutableList.of(query));
    }

    public void batchSuccess(BatchStatement.Type batchType,
                             List<? extends CQLStatement> statements,
                             List<String> queries,
                             List<byte[][]> values,
                             QueryOptions options,
                             QueryState state,
                             long queryStartTimeMillis,
                             Message.Response response)
    {
        UUID batchId = null;
        if (!filter.isFiltered(AuditLogEntryType.BATCH))
        {
            batchId = UUID.randomUUID(); // lazy init only if needed, to reduce overheads
            log(new AuditLogEntry.Builder(state)
                                   .setOperation("BatchId:[" + batchId + "] - BATCH of [" + statements.size() + "] statements")
                                   .setOptions(options)
                                   .setTimestamp(queryStartTimeMillis)
                                   .setBatch(batchId)
                                   .setType(AuditLogEntryType.BATCH)
                                   .build());
        }

        for (int i = 0; i < statements.size(); i++)
        {
            CQLStatement statement = statements.get(i);
            if (filter.isFiltered(statement.getAuditLogContext()))
                continue;

            if (batchId == null)
                batchId = UUID.randomUUID();

            log(new AuditLogEntry.Builder(state)
                                  .setType(statement.getAuditLogContext().auditLogEntryType)
                                  .setOperation(queries.get(i))
                                  .setTimestamp(queryStartTimeMillis)
                                  .setScope(statement)
                                  .setKeyspace(state, statement)
                                  .setOptions(options)
                                  .setBatch(batchId)
                                  .build());

        }
    }

    public void batchFailure(BatchStatement.Type batchType, List<? extends CQLStatement> statements, List<String> queries, List<byte[][]> values, QueryOptions options, QueryState state, Exception cause)
    {
        int statementCount = statements.isEmpty() && values != null ? values.size() : statements.size();
        String auditMessage = String.format("BATCH of %d statements at consistency %s", statementCount, options.getConsistency());
        AuditLogEntry entry = new AuditLogEntry.Builder(state).setOperation(auditMessage)
                                                              .setOptions(options)
                                                              .setType(AuditLogEntryType.BATCH)
                                                              .build();
        log(entry, cause, queries);
    }

    public void prepareSuccess(CQLStatement statement, String query, QueryState state, long queryTime, ResultMessage.Prepared response)
    {
        AuditLogEntry entry = new AuditLogEntry.Builder(state).setOperation(query)
                                                              .setType(AuditLogEntryType.PREPARE_STATEMENT)
                                                              .setScope(statement)
                                                              .setKeyspace(statement)
                                                              .build();
        log(entry);
    }

    public void prepareFailure(@Nullable CQLStatement stmt, @Nullable String query, QueryState state, Exception cause)
    {
        AuditLogEntry entry = new AuditLogEntry.Builder(state).setOperation(query)
//                                                              .setKeyspace(keyspace) // todo: do we need this? very much special case compared to the others
                                                              .setType(AuditLogEntryType.PREPARE_STATEMENT)
                                                              .build();
        log(entry, cause);
    }

    public void authSuccess(QueryState state)
    {
        AuditLogEntry entry = new AuditLogEntry.Builder(state).setOperation("LOGIN SUCCESSFUL")
                                                              .setType(AuditLogEntryType.LOGIN_SUCCESS)
                                                              .build();
        log(entry);
    }

    public void authFailure(QueryState state, Exception cause)
    {
        AuditLogEntry entry = new AuditLogEntry.Builder(state).setOperation("LOGIN FAILURE")
                                                              .setType(AuditLogEntryType.LOGIN_ERROR)
                                                              .build();
        log(entry, cause);
    }

    private String obfuscatePasswordInformation(Exception e, List<String> queries)
    {
        // A syntax error may reveal the password in the form of 'line 1:33 mismatched input 'secret_password''
        if (e instanceof SyntaxException && queries != null && !queries.isEmpty())
        {
            for (String query : queries)
            {
                if (toLowerCaseLocalized(query).contains(PasswordObfuscator.PASSWORD_TOKEN))
                    return "Syntax Exception. Obscured for security reasons.";
            }
        }
        else if (e instanceof PasswordPolicyGuardrail.PasswordGuardrailException)
        {
            return ((PasswordPolicyGuardrail.PasswordGuardrailException) e).redactedMessage;
        }

        return PasswordObfuscator.obfuscate(e.getMessage());
    }

    private static class JmxFormatter
    {
        private static String user(Subject subject)
        {
            if (subject == null)
                return "null";
            StringJoiner joiner = new StringJoiner(", ");
            for (Principal principal : subject.getPrincipals())
                joiner.add(Objects.toString(principal));
            return joiner.toString();
        }

        private static String method(Method method, Object[] args)
        {
            String argsFmt = "";
            if (args != null)
            {
                StringJoiner joiner = new StringJoiner(", ");
                for (Object arg : args)
                    joiner.add(Objects.toString(arg));
                argsFmt = joiner.toString();
            }
            return String.format("%s#%s(%s)", method.getDeclaringClass().getCanonicalName(), method.getName(), argsFmt);
        }
    }

    @Override
    public void onInvocation(Subject subject, Method method, Object[] args)
    {
        if (filter.isFiltered(AuditLogEntryCategory.JMX))
            return;

        AuditLogEntry entry = new AuditLogEntry.Builder(JMX)
                              .setOperation(String.format("JMX INVOCATION: %s", JmxFormatter.method(method, args)))
                              .setUser(JmxFormatter.user(subject))
                              .build();
        log(entry);
    }

    @Override
    public void onFailure(Subject subject, Method method, Object[] args, Exception exception)
    {
        if (filter.isFiltered(AuditLogEntryCategory.JMX))
            return;

        AuditLogEntry entry = new AuditLogEntry.Builder(JMX)
                              .setOperation(String.format("JMX FAILURE: %s due to %s", JmxFormatter.method(method, args), exception.getClass().getSimpleName()))
                              .setUser(JmxFormatter.user(subject))
                              .build();
        log(entry, exception);
    }

    private class JmxHandler implements InvocationHandler
    {
        private MBeanServer mbs = null;

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable
        {
            // See AuthorizationProxy.invoke
            if ("setMBeanServer".equals(method.getName()))
            {
                if (args[0] == null)
                    throw new IllegalArgumentException("Null MBeanServer");

                if (mbs != null)
                    throw new IllegalArgumentException("MBeanServer already initialized");

                mbs = (MBeanServer) args[0];
                return null;
            }

            AccessControlContext acc = AccessController.getContext();
            Subject subject = Subject.getSubject(acc);

            try
            {
                Object invoke = method.invoke(mbs, args);
                AuditLogManager.this.onInvocation(subject, method, args);
                return invoke;
            }
            catch (InvocationTargetException e)
            {
                AuditLogManager.instance.onFailure(subject, method, args, e);
                throw e.getCause();
            }
        }
    }

    private MBeanServerForwarder createMBeanServerForwarder()
    {
        InvocationHandler handler = new JmxHandler();
        Class<?>[] interfaces = { MBeanServerForwarder.class };
        Object proxy = Proxy.newProxyInstance(MBeanServerForwarder.class.getClassLoader(), interfaces, handler);
        return (MBeanServerForwarder) proxy;
    }

    @VisibleForTesting
    void resetMBeanServerForwarder()
    {
        this.mbsf = createMBeanServerForwarder();
    }

    public MBeanServerForwarder getMBeanServerForwarder()
    {
        return mbsf;
    }
}
