/*
 * Licensed to the Apache Software Foundation (ASF) under one or more contributor license
 * agreements. See the NOTICE file distributed with this work for additional information regarding
 * copyright ownership. The ASF licenses this file to You under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance with the License. You may obtain a
 * copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License
 * is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
 * or implied. See the License for the specific language governing permissions and limitations under
 * the License.
 */

package org.apache.geode.cache.wan.internal.client.locator;

import static org.apache.geode.internal.lang.utils.JavaWorkarounds.computeIfAbsent;

import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.NotNull;

import org.apache.geode.cache.client.internal.locator.wan.LocatorMembershipListener;
import org.apache.geode.distributed.internal.DistributionConfig;
import org.apache.geode.distributed.internal.InternalDistributedSystem;
import org.apache.geode.distributed.internal.membership.adapter.auth.GMSAuthenticator;
import org.apache.geode.internal.CopyOnWriteHashSet;
import org.apache.geode.internal.admin.remote.DistributionLocatorId;
import org.apache.geode.internal.cache.tier.sockets.Handshake;
import org.apache.geode.internal.security.Credentials;
import org.apache.geode.internal.security.SecurityService;
import org.apache.geode.logging.internal.log4j.api.LogService;
import org.apache.geode.security.GemFireSecurityException;
import org.apache.geode.security.ResourcePermission.Operation;
import org.apache.geode.security.ResourcePermission.Resource;
import org.apache.geode.util.internal.GeodeGlossary;

/**
 * This is a helper class which helps to add the locator information to the allLocatorInfoMap.
 */
public class LocatorHelper {

  private static final Logger logger = LogService.getLogger();

  /**
   * Returns the properties this member presents when it connects to a cluster, or {@code null} if
   * it has none.
   */
  static Properties getMemberProperties(DistributionConfig config) {
    final InternalDistributedSystem system = InternalDistributedSystem.getConnectedInstance();
    final DistributionConfig memberConfig = system == null ? config : system.getConfig();
    final Properties securityProperties = memberConfig.getSecurityProps();
    if (securityProperties == null) {
      return null;
    }
    final String authInit = memberConfig.getSecurityPeerAuthInit();
    if (StringUtils.isBlank(authInit)) {
      return Credentials.getCredentials(securityProperties);
    }
    if (system == null) {
      return null;
    }
    try {
      return Handshake.getCredentials(authInit, securityProperties,
          system.getDistributedMember(), true, system.getLogWriter(),
          system.getSecurityLogWriter());
    } catch (GemFireSecurityException e) {
      logger.warn("Locator membership listener could not obtain member properties: {}",
          e.getMessage());
      return null;
    }
  }

  /**
   * When set to {@code true}, properties are optional in a locator exchange.
   */
  static final String EXCHANGE_PROPERTIES_OPTIONAL_PROPERTY =
      GeodeGlossary.GEMFIRE_PREFIX + "WANLocator.EXCHANGE_PROPERTIES_OPTIONAL";

  /**
   * Returns whether a locator exchange that presents the given properties is accepted by this
   * member's cluster.
   *
   * @param properties the properties presented, or {@code null} if none were
   */
  static boolean isAccepted(Properties properties, DistributionConfig config) {
    if (properties == null && Boolean.getBoolean(EXCHANGE_PROPERTIES_OPTIONAL_PROPERTY)) {
      return true;
    }
    final InternalDistributedSystem system = InternalDistributedSystem.getConnectedInstance();
    if (system == null) {
      return StringUtils.isBlank(config.getSecurityManager())
          && StringUtils.isBlank(config.getSecurityPeerAuthenticator());
    }
    final SecurityService securityService = system.getSecurityService();
    if (!securityService.isIntegratedSecurity()) {
      return new GMSAuthenticator(system.getSecurityProperties(), securityService,
          system.getSecurityLogWriter(), system.getLogWriter()).authenticate(null,
              properties) == null;
    }
    if (properties == null) {
      return false;
    }
    try {
      securityService.login(properties);
      try {
        securityService.authorize(Resource.CLUSTER, Operation.MANAGE);
      } finally {
        securityService.logout();
      }
      return true;
    } catch (GemFireSecurityException e) {
      return false;
    }
  }

  /**
   * This method adds the given locator to allLocatorInfoMap. It also invokes a locatorListener to
   * inform other locators in allLocatorInfoMap about this newly added locator.
   */
  public static boolean addLocator(int distributedSystemId, DistributionLocatorId locator,
      LocatorMembershipListener locatorListener, DistributionLocatorId sourceLocator) {
    final ConcurrentMap<Integer, Set<DistributionLocatorId>> allLocatorsInfo = locatorListener
        .getAllLocatorsInfo();
    Set<DistributionLocatorId> locatorsSet = new CopyOnWriteHashSet<>();
    locatorsSet.add(locator);
    Set<DistributionLocatorId> existingValue =
        allLocatorsInfo.putIfAbsent(distributedSystemId, locatorsSet);
    if (existingValue != null) {
      if (!locator.getMemberName().equals(DistributionConfig.DEFAULT_NAME)) {
        final DistributionLocatorId existingLocator =
            getLocatorWithSameMemberName(existingValue, locator);

        if (existingLocator != null) {
          // if locator with same name exist, check did all parameters are same
          if (!locator.detailCompare(existingLocator)) {
            // some parameters had changed for existing locator replace it
            if (existingLocator.getTimeStamp() > locator.getTimeStamp()) {
              return false;
            }

            existingValue.remove(existingLocator);
            final ConcurrentMap<Integer, Set<String>> allServerLocatorsInfo = locatorListener
                .getAllServerLocatorsInfo();
            Set<String> allLocators = allServerLocatorsInfo.get(distributedSystemId);
            allLocators.remove(existingLocator.toString());
            existingValue.add(locator);
            addServerLocator(distributedSystemId, locatorListener, locator);
            locatorListener.locatorJoined(distributedSystemId, locator, sourceLocator);
            return true;
          }
          return false;
        } else if (!existingValue.contains(locator)) {
          existingValue.add(locator);
          addServerLocator(distributedSystemId, locatorListener, locator);
          locatorListener.locatorJoined(distributedSystemId, locator, sourceLocator);
          return true;

        } else {
          DistributionLocatorId oldLocator =
              getLocatorFromCollection(existingValue, locator);

          if (oldLocator == null) {
            return false;
          }

          if (oldLocator.getTimeStamp() > locator.getTimeStamp()) {
            return false;
          }

          // for new member name, existing host[port] received
          // replace it, to contain the latest info
          existingValue.remove(oldLocator);
          // member name is not used in equals(), so this is the way to replace old locator
          existingValue.add(locator);
          locatorListener.locatorJoined(distributedSystemId, locator, sourceLocator);
          return true;

        }

      } else if (!existingValue.contains(locator)) {
        existingValue.add(locator);
        addServerLocator(distributedSystemId, locatorListener, locator);
        locatorListener.locatorJoined(distributedSystemId, locator, sourceLocator);

      } else {
        return false;

      }

    } else {
      addServerLocator(distributedSystemId, locatorListener, locator);
      locatorListener.locatorJoined(distributedSystemId, locator, sourceLocator);
    }
    return true;
  }

  /**
   * Add given locator to the locatorListener's allServerLocatorsInfo map.
   */
  static void addServerLocator(final @NotNull Integer distributedSystemId,
      final @NotNull LocatorMembershipListener locatorListener,
      final @NotNull DistributionLocatorId locator) {
    computeIfAbsent(locatorListener.getAllServerLocatorsInfo(), distributedSystemId,
        k -> new CopyOnWriteHashSet<>()).add(locator.marshalForClients());
  }

  /**
   * This method adds the map of locators info sent by other locator to this locator's
   * allLocatorInfo
   */
  public static boolean addExchangedLocators(Map<Integer, Set<DistributionLocatorId>> locators,
      LocatorMembershipListener locatorListener) {

    ConcurrentMap<Integer, Set<DistributionLocatorId>> allLocators =
        locatorListener.getAllLocatorsInfo();
    if (!allLocators.equals(locators)) {
      for (Map.Entry<Integer, Set<DistributionLocatorId>> entry : locators.entrySet()) {
        Set<DistributionLocatorId> existingValue = allLocators.putIfAbsent(entry.getKey(),
            new CopyOnWriteHashSet<>(entry.getValue()));

        if (existingValue != null) {
          Set<DistributionLocatorId> localLocators = allLocators.get(entry.getKey());
          if (!localLocators.equals(entry.getValue())) {
            entry.getValue().removeAll(localLocators);
            for (DistributionLocatorId locator : entry.getValue()) {
              if (!locator.getMemberName().equals(DistributionConfig.DEFAULT_NAME)
                  && !localLocators.isEmpty()) {
                DistributionLocatorId existingLocator =
                    getLocatorWithSameMemberName(localLocators, locator);

                // if locator received in response, is already stored in local collection,
                // ignore this info
                if (existingLocator != null) {
                  continue;
                }

              }
              localLocators.add(locator);
              addServerLocator(entry.getKey(), locatorListener, locator);
              locatorListener.locatorJoined(entry.getKey(), locator, null);
            }
          }

        } else {
          for (DistributionLocatorId locator : entry.getValue()) {
            addServerLocator(entry.getKey(), locatorListener, locator);
            locatorListener.locatorJoined(entry.getKey(), locator, null);
          }
        }
      }
      return true;
    }
    return false;
  }

  /**
   * This method gets locator with specific member name from collection of locators
   */
  private static DistributionLocatorId getLocatorWithSameMemberName(
      Set<DistributionLocatorId> locatorSet, DistributionLocatorId locator) {
    for (DistributionLocatorId locElement : locatorSet) {
      if (locator.getMemberName().equals(locElement.getMemberName())) {
        return locElement;
      }
    }
    return null;
  }

  /**
   * This method gets locator equal to specified from collection of locators
   */
  private static DistributionLocatorId getLocatorFromCollection(
      Set<DistributionLocatorId> locatorSet, DistributionLocatorId locator) {
    for (DistributionLocatorId locElement : locatorSet) {
      if (locator.equals(locElement)) {
        return locElement;
      }
    }
    return null;
  }

}
