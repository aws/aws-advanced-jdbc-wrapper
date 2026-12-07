/*
 * Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License").
 * You may not use this file except in compliance with the License.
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

package software.amazon.jdbc.util;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.checkerframework.checker.nullness.qual.Nullable;

public class RdsUtils {

  // Aurora DB clusters support different endpoints. More details about Aurora RDS endpoints
  // can be found at
  // https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/Aurora.Overview.Endpoints.html
  //
  // Details how to use RDS Proxy endpoints can be found at
  // https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/rds-proxy-endpoints.html
  //
  // Values like "<...>" depend on particular Aurora cluster.
  // For example: "<database-cluster-name>"
  //
  //
  //
  // Cluster (Writer) Endpoint: <database-cluster-name>.cluster-<xyz>.<aws-region>.rds.amazonaws.com
  // Example: test-postgres.cluster-123456789012.us-east-2.rds.amazonaws.com
  //
  // Cluster Reader Endpoint: <database-cluster-name>.cluster-ro-<xyz>.<aws-region>.rds.amazonaws.com
  // Example: test-postgres.cluster-ro-123456789012.us-east-2.rds.amazonaws.com
  //
  // Cluster Custom Endpoint: <cluster-name-alias>.cluster-custom-<xyz>.<aws-region>.rds.amazonaws.com
  // Example: test-postgres-alias.cluster-custom-123456789012.us-east-2.rds.amazonaws.com
  //
  // Instance Endpoint: <instance-name>.<xyz>.<aws-region>.rds.amazonaws.com
  // Example: test-postgres-instance-1.123456789012.us-east-2.rds.amazonaws.com
  //
  // Cluster Group Writer Endpoint: <cluster-group-id>.rw-<xyz>.db-cluster-group.<aws-region>.rds.amazonaws.com
  // Example: test-postgres-group.rw-c7qgg0siobwq.db-cluster-group.us-east-1.rds.amazonaws.com
  //
  // Cluster Group Reader Endpoint: <cluster-group-id>.ro-<xyz>.db-cluster-group.<aws-region>.rds.amazonaws.com
  // Example: test-postgres-group.ro-c7qgg0siobwq.db-cluster-group.us-east-1.rds.amazonaws.com
  //
  // Data Group Writer Endpoint: <data-group-endpoint-name>.<xyz>.data-group.<aws-region>.rds.amazonaws.com
  // Example: test-postgres-data.c7qgg0siobwq.data-group.us-east-1.rds.amazonaws.com
  //
  // Data Group Reader Endpoint: <data-group-endpoint-name>.ro-<xyz>.data-group.<aws-region>.rds.amazonaws.com
  // Example: test-postgres-data.ro-c7qgg0siobwq.data-group.us-east-1.rds.amazonaws.com
  //
  //
  //
  // Similar endpoints for China regions have different structure and are presented below.
  // https://docs.amazonaws.cn/en_us/aws/latest/userguide/endpoints-Ningxia.html
  // https://docs.amazonaws.cn/en_us/aws/latest/userguide/endpoints-Beijing.html
  //
  // Cluster (Writer) Endpoint: <database-cluster-name>.cluster-<xyz>.rds.<aws-region>.amazonaws.com.cn
  // Example: test-postgres.cluster-123456789012.rds.cn-northwest-1.amazonaws.com.cn
  //
  // Cluster Reader Endpoint: <database-cluster-name>.cluster-ro-<xyz>.rds.<aws-region>.amazonaws.com.cn
  // Example: test-postgres.cluster-ro-123456789012.rds.cn-northwest-1.amazonaws.com.cn
  //
  // Cluster Custom Endpoint: <cluster-name-alias>.cluster-custom-<xyz>.rds.<aws-region>.amazonaws.com.cn
  // Example: test-postgres-alias.cluster-custom-123456789012.rds.cn-northwest-1.amazonaws.com.cn
  //
  // Instance Endpoint: <instance-name>.<xyz>.rds.<aws-region>.amazonaws.com.cn
  // Example: test-postgres-instance-1.123456789012.rds.cn-northwest-1.amazonaws.com.cn
  //
  //
  //
  // Governmental endpoints
  // https://aws.amazon.com/compliance/fips/#FIPS_Endpoints_by_Service
  // https://docs.aws.amazon.com/AWSJavaSDK/latest/javadoc/com/amazonaws/services/s3/model/Region.html
  //
  //
  // Aurora Global Database
  // https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/Concepts.Aurora_Fea_Regions_DB-eng.Feature.GlobalDatabase.html
  // Global Database Endpoint: <gdb-name>.global-<xyz>.global.rds.amazonaws.com
  // Example: test-global-db-name.global-123456789012.global.rds.amazonaws.com
  //
  //
  // RDS Proxy
  // RDS Proxy Endpoint: <proxy-name>.proxy-<xyz>.<aws-region>.rds.amazonaws.com
  // Example: test-rds-proxy-name.proxy-123456789012.us-east-2.rds.amazonaws.com
  //
  // RDS Proxy Custom Endpoint: <custom-endpoint-name>.endpoint.proxy-<xyz>.<aws-region>.rds.amazonaws.com
  // Example: test-custom-endpoint-name.endpoint.proxy-123456789012.us-east-2.rds.amazonaws.com

  private static final Pattern AURORA_DNS_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\."
              + "(?<dns>proxy-|cluster-|cluster-ro-|cluster-custom-|shardgrp-)?"
              + "(?<domain>[a-zA-Z0-9]+\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.(rds|rds-fips)\\.amazonaws\\.(com|au|eu|uk)\\.?)$",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern AURORA_CLUSTER_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\."
              + "(?<dns>cluster-|cluster-ro-)+"
              + "(?<domain>[a-zA-Z0-9]+\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.(rds|rds-fips)\\.amazonaws\\.(com|au|eu|uk)\\.?)$",
          Pattern.CASE_INSENSITIVE);
  private static final Pattern AURORA_CLUSTER_GROUP_DNS_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\."
              + "(?<dns>rw-|ro-)"
              + "(?<domain>[a-zA-Z0-9]+\\.db-cluster-group\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.(rds|rds-fips)\\.amazonaws\\.(com|au|eu|uk)\\.?)$",
          Pattern.CASE_INSENSITIVE);
  private static final Pattern AURORA_DATA_GROUP_DNS_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\."
              + "(?<dns>ro-)?"
              + "(?<domain>[a-zA-Z0-9]+\\.data-group\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.(rds|rds-fips)\\.amazonaws\\.(com|au|eu|uk)\\.?)$",
          Pattern.CASE_INSENSITIVE);
  private static final Pattern AURORA_LIMITLESS_CLUSTER_PATTERN =
      Pattern.compile(
          "(?<instance>.+)\\."
              + "(?<dns>shardgrp-)+"
              + "(?<domain>[a-zA-Z0-9]+\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.(rds|rds-fips)\\.(amazonaws\\.com\\.?|amazonaws\\.eu\\.?|amazonaws\\.au\\.?|amazonaws\\.uk\\.?"
              + "|amazonaws\\.com\\.cn\\.?|sc2s\\.sgov\\.gov\\.?|c2s\\.ic\\.gov\\.?))$",
          Pattern.CASE_INSENSITIVE);
  private static final Pattern AURORA_CHINA_DNS_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\."
              + "(?<dns>proxy-|cluster-|cluster-ro-|cluster-custom-|shardgrp-)?"
              + "(?<domain>[a-zA-Z0-9]+\\.(rds|rds-fips)\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.amazonaws\\.com\\.cn\\.?)$",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern AURORA_CHINA_CLUSTER_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\."
              + "(?<dns>cluster-|cluster-ro-)+"
              + "(?<domain>[a-zA-Z0-9]+\\.(rds|rds-fips)\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.amazonaws\\.com\\.cn\\.?)$",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern AURORA_OLD_CHINA_DNS_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\."
              + "(?<dns>proxy-|cluster-|cluster-ro-|cluster-custom-|shardgrp-)?"
              + "(?<domain>[a-zA-Z0-9]+\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.(rds|rds-fips)\\.amazonaws\\.com\\.cn\\.?)$",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern AURORA_OLD_CHINA_CLUSTER_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\."
              + "(?<dns>cluster-|cluster-ro-)+"
              + "(?<domain>[a-zA-Z0-9]+\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.(rds|rds-fips)\\.amazonaws\\.com\\.cn\\.?)$",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern AURORA_GOV_DNS_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\."
              + "(?<dns>proxy-|cluster-|cluster-ro-|cluster-custom-|shardgrp-)?"
              + "(?<domain>[a-zA-Z0-9]+\\.(rds|rds-fips)\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.(amazonaws\\.com\\.?|c2s\\.ic\\.gov\\.?|sc2s\\.sgov\\.gov\\.?))$",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern AURORA_GOV_CLUSTER_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\."
              + "(?<dns>cluster-|cluster-ro-)+"
              + "(?<domain>[a-zA-Z0-9]+\\.(rds|rds-fips)\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.(amazonaws\\.com\\.?|c2s\\.ic\\.gov\\.?|sc2s\\.sgov\\.gov\\.?))$",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern ELB_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\.elb\\."
              + "((?<region>[a-zA-Z0-9\\-]+)\\.amazonaws\\.(com|au|eu|uk)\\.?)$",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern IP_V4 =
      Pattern.compile(
          "^(([1-9]|[1-9][0-9]|1[0-9]{2}|2[0-4][0-9]|25[0-5])\\.){1}"
              + "(([0-9]|[1-9][0-9]|1[0-9]{2}|2[0-4][0-9]|25[0-5])\\.){2}"
              + "([0-9]|[1-9][0-9]|1[0-9]{2}|2[0-4][0-9]|25[0-5])$");
  private static final Pattern IP_V6 = Pattern.compile("^[0-9a-fA-F]{1,4}(:[0-9a-fA-F]{1,4}){7}$");
  private static final Pattern IP_V6_COMPRESSED =
      Pattern.compile(
          "^(([0-9A-Fa-f]{1,4}(:[0-9A-Fa-f]{1,4}){0,5})?)"
              + "::(([0-9A-Fa-f]{1,4}(:[0-9A-Fa-f]{1,4}){0,5})?)$");

  private static final Pattern BG_GREEN_HOST_PATTERN =
      Pattern.compile(
          ".*(?<prefix>-green-[0-9a-z]{6})\\..*",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern BG_GREEN_HOSTID_PATTERN =
      Pattern.compile(
          "(.*)-green-[0-9a-z]{6}",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern BG_OLD_HOST_PATTERN =
      Pattern.compile(
          ".*(?<prefix>-old1)\\..*",
          Pattern.CASE_INSENSITIVE);

  // https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/Concepts.Aurora_Fea_Regions_DB-eng.Feature.GlobalDatabase.html
  private static final Pattern AURORA_GLOBAL_WRITER_DNS_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\."
              + "(?<dns>global-)?"
              + "(?<domain>[a-zA-Z0-9]+\\.global\\.rds\\.amazonaws\\.com\\.?)$",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern[] RDS_DNS_PATTERNS = {
      AURORA_CLUSTER_GROUP_DNS_PATTERN,
      AURORA_DATA_GROUP_DNS_PATTERN,
      AURORA_DNS_PATTERN,
      AURORA_CHINA_DNS_PATTERN,
      AURORA_OLD_CHINA_DNS_PATTERN,
      AURORA_GOV_DNS_PATTERN,
      AURORA_GLOBAL_WRITER_DNS_PATTERN};

  private static final Pattern RDS_PROXY_ENDPOINT_DNS_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\.endpoint\\."
              + "(?<dns>proxy-)?"
              + "(?<domain>[a-zA-Z0-9]+\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.rds\\.amazonaws\\.com\\.?)$",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern RDS_PROXY_ENDPOINT_CHINA_DNS_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\.endpoint\\."
              + "(?<dns>proxy-)+"
              + "(?<domain>[a-zA-Z0-9]+\\.rds\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.amazonaws\\.com\\.cn\\.?)$",
          Pattern.CASE_INSENSITIVE);

  private static final Pattern RDS_PROXY_ENDPOINT_OLD_CHINA_DNS_PATTERN =
      Pattern.compile(
          "^(?<instance>.+)\\.endpoint\\."
              + "(?<dns>proxy-)?"
              + "(?<domain>[a-zA-Z0-9]+\\.(?<region>[a-zA-Z0-9\\-]+)"
              + "\\.rds\\.amazonaws\\.com\\.cn\\.?)$",
          Pattern.CASE_INSENSITIVE);

  // isRdsProxyEndpointDns() skips these patterns for hosts without ENDPOINT_LABEL, so each of them must require it.
  private static final Pattern[] RDS_PROXY_ENDPOINT_PATTERNS = {
      RDS_PROXY_ENDPOINT_DNS_PATTERN,
      RDS_PROXY_ENDPOINT_CHINA_DNS_PATTERN,
      RDS_PROXY_ENDPOINT_OLD_CHINA_DNS_PATTERN};

  // One cache per pattern list, so a result is only ever read by lookups that use the same patterns.
  private static final Map<String, HostMatch> rdsDnsMatches = new ConcurrentHashMap<>();
  private static final Map<String, HostMatch> rdsProxyEndpointMatches = new ConcurrentHashMap<>();

  // Hosts that match nothing are cached too, but any host name can end up here, so each set stops growing at this
  // size. A miss that is not cached is matched again, which gives the same result.
  static final int MAX_CACHED_MISSES = 1000;
  static final Set<String> rdsDnsMisses = ConcurrentHashMap.newKeySet();
  static final Set<String> rdsProxyEndpointMisses = ConcurrentHashMap.newKeySet();

  private static final String ENDPOINT_LABEL = ".endpoint.";
  private static final String INSTANCE_GROUP = "instance";
  private static final String DNS_GROUP = "dns";
  private static final String DOMAIN_GROUP = "domain";
  private static final String REGION_GROUP = "region";
  private static final AtomicReference<@Nullable Function<String, String>> prepareHostFunc =
      new AtomicReference<>(null);

  public boolean isRdsClusterDns(final String host) {
    final String dnsGroup = getDnsGroup(getPreparedHost(host));
    return dnsGroup != null && (dnsGroup.equalsIgnoreCase("cluster-") || dnsGroup.equalsIgnoreCase("cluster-ro-"));
  }

  public boolean isRdsCustomClusterDns(final String host) {
    final String dnsGroup = getDnsGroup(getPreparedHost(host));
    return dnsGroup != null && dnsGroup.equalsIgnoreCase("cluster-custom-");
  }

  public boolean isRdsDns(final String host) {
    return getRdsDnsMatch(getPreparedHost(host)) != HostMatch.NO_MATCH;
  }

  public boolean isRdsInstance(final String host) {
    final String preparedHost = getPreparedHost(host);
    return getDnsGroup(preparedHost) == null && isRdsDns(preparedHost) && !isDataGroupDns(preparedHost);
  }

  public boolean isRdsProxyDns(final String host) {
    final String dnsGroup = getDnsGroup(getPreparedHost(host));
    return dnsGroup != null && dnsGroup.equalsIgnoreCase("proxy-");
  }

  public boolean isRdsProxyEndpointDns(final String host) {
    final String preparedHost = getPreparedHost(host);
    if (StringUtils.isNullOrEmpty(preparedHost) || !hasEndpointLabel(preparedHost)) {
      return false;
    }

    // The instance group is required in every proxy endpoint pattern, so a DNS group means a full match.
    return getRdsProxyEndpointMatch(preparedHost).dns != null;
  }

  public @Nullable String getRdsClusterId(final String host) {
    final String preparedHost = getPreparedHost(host);
    if (StringUtils.isNullOrEmpty(preparedHost)) {
      return null;
    }

    final HostMatch match = getRdsDnsMatch(preparedHost);
    if ((match.dns != null && !isGlobalWriterDnsGroup(match.dns)) || match.dataGroup) {
      return match.instance;
    }

    return null;
  }

  /**
   * Returns the Global Database identifier from a global writer endpoint, or null for any other host. Unlike
   * {@link #getRdsClusterId(String)}, which returns the name of a regional DB cluster, this returns the name of a
   * global cluster.
   *
   * @param host the host name to parse
   * @return the global cluster identifier, or null if the host is not a global writer endpoint
   */
  public @Nullable String getRdsGlobalClusterId(final String host) {
    final String preparedHost = getPreparedHost(host);
    if (StringUtils.isNullOrEmpty(preparedHost)) {
      return null;
    }

    final HostMatch match = getRdsDnsMatch(preparedHost);
    if (isGlobalWriterDnsGroup(match.dns)) {
      return match.instance;
    }

    return null;
  }

  public @Nullable String getRdsInstanceId(final String host) {
    final String preparedHost = getPreparedHost(host);
    if (StringUtils.isNullOrEmpty(preparedHost)) {
      return null;
    }

    final HostMatch match = getRdsDnsMatch(preparedHost);
    return match.dns == null && !match.dataGroup ? match.instance : null;
  }

  public String getRdsInstanceHostPattern(final String host) {
    final String preparedHost = getPreparedHost(host);
    if (StringUtils.isNullOrEmpty(preparedHost)) {
      return "?";
    }

    final HostMatch match = getRdsDnsMatch(preparedHost);
    if (isGlobalWriterDnsGroup(match.dns)) {
      // A global writer endpoint has no AWS region, so no instance endpoint pattern can be built from it.
      return "?";
    }
    return match.domain == null ? "?" : "?." + match.domain;
  }

  public @Nullable String getRdsRegion(final String host) {
    final String preparedHost = getPreparedHost(host);
    if (StringUtils.isNullOrEmpty(preparedHost)) {
      return null;
    }

    final String region = getRdsDnsMatch(preparedHost).region;
    if (region != null) {
      return region;
    }

    final Matcher elbMatcher = ELB_PATTERN.matcher(preparedHost);
    if (elbMatcher.find()) {
      return getRegexGroup(elbMatcher, REGION_GROUP);
    }
    return null;
  }

  public boolean isSameRegion(final @Nullable String host1, final @Nullable String host2) {
    if (StringUtils.isNullOrEmpty(host1) || StringUtils.isNullOrEmpty(host2)) {
      return false;
    }
    final String host1Region = this.getRdsRegion(host1);
    final String host2Region = this.getRdsRegion(host2);
    return host1Region != null && host1Region.equalsIgnoreCase(host2Region);
  }

  public boolean isWriterClusterDns(final String host) {
    final String dnsGroup = getDnsGroup(getPreparedHost(host));
    return dnsGroup != null && dnsGroup.equalsIgnoreCase("cluster-");
  }

  public boolean isReaderClusterDns(final String host) {
    final String dnsGroup = getDnsGroup(getPreparedHost(host));
    return dnsGroup != null && dnsGroup.equalsIgnoreCase("cluster-ro-");
  }

  public boolean isLimitlessDbShardGroupDns(final String host) {
    final String dnsGroup = getDnsGroup(getPreparedHost(host));
    return dnsGroup != null && dnsGroup.equalsIgnoreCase("shardgrp-");
  }

  public @Nullable String getRdsClusterHostUrl(final String host) {
    final String preparedHost = getPreparedHost(host);
    if (StringUtils.isNullOrEmpty(preparedHost)) {
      return null;
    }

    final Matcher matcher = AURORA_CLUSTER_PATTERN.matcher(preparedHost);
    if (matcher.find()) {
      return preparedHost.replaceAll(AURORA_CLUSTER_PATTERN.pattern(), "${instance}.cluster-${domain}");
    }
    final Matcher chinaMatcher = AURORA_CHINA_CLUSTER_PATTERN.matcher(preparedHost);
    if (chinaMatcher.find()) {
      return preparedHost.replaceAll(AURORA_CHINA_CLUSTER_PATTERN.pattern(), "${instance}.cluster-${domain}");
    }
    final Matcher oldChinaMatcher = AURORA_OLD_CHINA_CLUSTER_PATTERN.matcher(preparedHost);
    if (oldChinaMatcher.find()) {
      return preparedHost.replaceAll(AURORA_OLD_CHINA_CLUSTER_PATTERN.pattern(), "${instance}.cluster-${domain}");
    }
    final Matcher govMatcher = AURORA_GOV_CLUSTER_PATTERN.matcher(preparedHost);
    if (govMatcher.find()) {
      return preparedHost.replaceAll(AURORA_GOV_CLUSTER_PATTERN.pattern(), "${instance}.cluster-${domain}");
    }
    final Matcher limitlessMatcher = AURORA_LIMITLESS_CLUSTER_PATTERN.matcher(preparedHost);
    if (limitlessMatcher.find()) {
      return preparedHost.replaceAll(AURORA_LIMITLESS_CLUSTER_PATTERN.pattern(), "${instance}.shardgrp-${domain}");
    }
    return null;
  }

  public boolean isGlobalDbWriterClusterDns(final String host) {
    return isGlobalWriterDnsGroup(getDnsGroup(getPreparedHost(host)));
  }

  public boolean isClusterGroupWriterDns(final String host) {
    final String dnsGroup = getDnsGroup(getPreparedHost(host));
    return dnsGroup != null && dnsGroup.equalsIgnoreCase("rw-");
  }

  public boolean isClusterGroupReaderDns(final String host) {
    final String preparedHost = getPreparedHost(host);
    final String dnsGroup = getDnsGroup(preparedHost);
    return dnsGroup != null && dnsGroup.equalsIgnoreCase("ro-") && !isDataGroupDns(preparedHost);
  }

  public boolean isDataGroupWriterDns(final String host) {
    final String preparedHost = getPreparedHost(host);
    return isDataGroupDns(preparedHost) && getDnsGroup(preparedHost) == null;
  }

  public boolean isDataGroupReaderDns(final String host) {
    final String preparedHost = getPreparedHost(host);
    final String dnsGroup = getDnsGroup(preparedHost);
    return dnsGroup != null && dnsGroup.equalsIgnoreCase("ro-") && isDataGroupDns(preparedHost);
  }

  public boolean isIP(final String ip) {
    return isIPv4(ip) || isIPv6(ip);
  }

  public boolean isIPv4(final String ip) {
    return !StringUtils.isNullOrEmpty(ip) && IP_V4.matcher(ip).matches();
  }

  public boolean isIPv6(final String ip) {
    return !StringUtils.isNullOrEmpty(ip)
        && (IP_V6.matcher(ip).matches() || IP_V6_COMPRESSED.matcher(ip).matches());
  }

  public boolean isDnsPatternValid(final String pattern) {
    return pattern.contains("?");
  }

  public RdsUrlType identifyRdsType(final String host) {
    if (StringUtils.isNullOrEmpty(host)) {
      return RdsUrlType.OTHER;
    }

    if (isIP(host)) {
      return RdsUrlType.IP_ADDRESS;
    } else if (isGlobalDbWriterClusterDns(host)) {
      return RdsUrlType.RDS_GLOBAL_WRITER_CLUSTER;
    } else if (isWriterClusterDns(host)) {
      return RdsUrlType.RDS_WRITER_CLUSTER;
    } else if (isReaderClusterDns(host)) {
      return RdsUrlType.RDS_READER_CLUSTER;
    } else if (isRdsCustomClusterDns(host)) {
      return RdsUrlType.RDS_CUSTOM_CLUSTER;
    } else if (isLimitlessDbShardGroupDns(host)) {
      return RdsUrlType.RDS_AURORA_LIMITLESS_DB_SHARD_GROUP;
    } else if (isClusterGroupWriterDns(host)) {
      return RdsUrlType.RDS_CLUSTER_GROUP_WRITER;
    } else if (isClusterGroupReaderDns(host)) {
      return RdsUrlType.RDS_CLUSTER_GROUP_READER;
    } else if (isDataGroupWriterDns(host)) {
      return RdsUrlType.RDS_DATA_GROUP_WRITER;
    } else if (isDataGroupReaderDns(host)) {
      return RdsUrlType.RDS_DATA_GROUP_READER;
    } else if (isRdsProxyDns(host)) {
      return RdsUrlType.RDS_PROXY;
    } else if (isRdsProxyEndpointDns(host)) {
      return RdsUrlType.RDS_PROXY_ENDPOINT;
    } else if (isRdsDns(host)) {
      return RdsUrlType.RDS_INSTANCE;
    } else {
      // ELB URLs will also be classified as other
      return RdsUrlType.OTHER;
    }
  }

  public String removePort(final String hostAndPort) {
    if (StringUtils.isNullOrEmpty(hostAndPort)) {
      return hostAndPort;
    }
    int index = hostAndPort.indexOf(":");
    if (index == -1) {
      return hostAndPort;
    }
    return hostAndPort.substring(0, index);
  }

  public boolean isGreenInstance(final String host) {
    final String preparedHost = getPreparedHost(host);
    return !StringUtils.isNullOrEmpty(preparedHost) && BG_GREEN_HOST_PATTERN.matcher(preparedHost).matches();
  }

  public boolean isOldInstance(final String host) {
    final String preparedHost = getPreparedHost(host);
    return !StringUtils.isNullOrEmpty(preparedHost) && BG_OLD_HOST_PATTERN.matcher(preparedHost).matches();
  }

  public boolean isNotOldInstance(final String host) {
    final String preparedHost = getPreparedHost(host);
    return StringUtils.isNullOrEmpty(preparedHost) || !BG_OLD_HOST_PATTERN.matcher(preparedHost).matches();
  }

  // Verify that provided host is a blue host name and contains neither green prefix nor old prefix.
  public boolean isNotGreenAndOldPrefixInstance(final String host) {
    final String preparedHost = getPreparedHost(host);
    return !StringUtils.isNullOrEmpty(preparedHost)
        && !BG_GREEN_HOST_PATTERN.matcher(preparedHost).matches()
        && !BG_OLD_HOST_PATTERN.matcher(preparedHost).matches();
  }

  public String removeGreenInstancePrefix(final String host) {
    if (StringUtils.isNullOrEmpty(host)) {
      return host;
    }
    final Matcher matcher = BG_GREEN_HOST_PATTERN.matcher(getPreparedHost(host));
    if (!matcher.matches()) {
      final Matcher hostIdMatcher = BG_GREEN_HOSTID_PATTERN.matcher(getPreparedHost(host));
      if (!hostIdMatcher.matches()) {
        return host;
      }
      final String strippedHostId = hostIdMatcher.group(1);
      return strippedHostId == null ? host : strippedHostId;
    }
    final String prefix = matcher.group("prefix");
    if (StringUtils.isNullOrEmpty(prefix)) {
      return host;
    }
    return host.replace(prefix + ".", ".");
  }

  private static HostMatch getRdsDnsMatch(final String host) {
    return getHostMatch(rdsDnsMatches, rdsDnsMisses, host, RDS_DNS_PATTERNS);
  }

  private static HostMatch getRdsProxyEndpointMatch(final String host) {
    return getHostMatch(rdsProxyEndpointMatches, rdsProxyEndpointMisses, host, RDS_PROXY_ENDPOINT_PATTERNS);
  }

  private static HostMatch getHostMatch(
      final Map<String, HostMatch> matches,
      final Set<String> misses,
      final String host,
      final Pattern[] patterns) {
    final @Nullable HostMatch cached = matches.get(host);
    if (cached != null) {
      return cached;
    }
    if (misses.contains(host)) {
      return HostMatch.NO_MATCH;
    }
    // Match outside the map so the regular expressions don't run while holding a ConcurrentHashMap bin lock.
    // Matching is deterministic, so a concurrent caller computing the same result is harmless.
    final HostMatch match = findMatch(host, patterns);
    if (match == HostMatch.NO_MATCH) {
      // The size check and the add are not atomic, so concurrent callers can overshoot the limit by a few entries.
      if (misses.size() < MAX_CACHED_MISSES) {
        misses.add(host);
      }
      return match;
    }
    final @Nullable HostMatch existing = matches.putIfAbsent(host, match);
    return existing == null ? match : existing;
  }

  private static HostMatch findMatch(final String host, final Pattern[] patterns) {
    for (Pattern pattern : patterns) {
      final Matcher matcher = pattern.matcher(host);
      if (matcher.find()) {
        return new HostMatch(
            getRegexGroup(matcher, INSTANCE_GROUP),
            getRegexGroup(matcher, DNS_GROUP),
            getRegexGroup(matcher, DOMAIN_GROUP),
            getRegexGroup(matcher, REGION_GROUP),
            pattern == AURORA_DATA_GROUP_DNS_PATTERN);
      }
    }
    return HostMatch.NO_MATCH;
  }

  private static @Nullable String getRegexGroup(final Matcher matcher, final String groupName) {
    try {
      return matcher.group(groupName);
    } catch (IllegalStateException | IllegalArgumentException e) {
      // Not every pattern defines every group: the global writer pattern has no region group.
      return null;
    }
  }

  // A data group writer endpoint has no DNS prefix, so its DNS group alone cannot tell it apart from an instance
  // endpoint, and a data group reader endpoint shares the "ro-" prefix with a cluster group reader endpoint.
  private boolean isDataGroupDns(final String host) {
    return !StringUtils.isNullOrEmpty(host) && getRdsDnsMatch(host).dataGroup;
  }

  // Every check for a Global Database writer endpoint goes through here, so they all agree on which hosts those are.
  private static boolean isGlobalWriterDnsGroup(final @Nullable String dnsGroup) {
    return "global-".equalsIgnoreCase(dnsGroup);
  }

  private static boolean hasEndpointLabel(final String host) {
    // The label starts with a dot, so only dot positions need comparing.
    for (int i = host.indexOf('.'); i >= 0; i = host.indexOf('.', i + 1)) {
      if (host.regionMatches(true, i, ENDPOINT_LABEL, 0, ENDPOINT_LABEL.length())) {
        return true;
      }
    }
    return false;
  }

  private @Nullable String getDnsGroup(final String host) {
    if (StringUtils.isNullOrEmpty(host)) {
      return null;
    }
    return getRdsDnsMatch(host).dns;
  }

  public static void clearCache() {
    rdsDnsMatches.clear();
    rdsProxyEndpointMatches.clear();
    rdsDnsMisses.clear();
    rdsProxyEndpointMisses.clear();
  }

  public static void setPrepareHostFunc(final Function<String, String> func) {
    prepareHostFunc.set(func);
  }

  public static void resetPrepareHostFunc() {
    prepareHostFunc.set(null);
  }

  private static String getPreparedHost(final String host) {
    final Function<String, String> func = prepareHostFunc.get();
    if (func == null) {
      return host;
    }
    final String preparedHost = func.apply(host);
    return preparedHost == null ? host : preparedHost;
  }

  /** The named groups of the first pattern in a list that matched a host, or NO_MATCH if none did. */
  private static final class HostMatch {
    static final HostMatch NO_MATCH = new HostMatch(null, null, null, null, false);

    final @Nullable String instance;
    final @Nullable String dns;
    final @Nullable String domain;
    final @Nullable String region;
    // A data group writer endpoint has no DNS prefix, so the groups alone cannot tell it from an instance endpoint.
    final boolean dataGroup;

    HostMatch(
        final @Nullable String instance,
        final @Nullable String dns,
        final @Nullable String domain,
        final @Nullable String region,
        final boolean dataGroup) {
      this.instance = instance;
      this.dns = dns;
      this.domain = domain;
      this.region = region;
      this.dataGroup = dataGroup;
    }
  }
}
