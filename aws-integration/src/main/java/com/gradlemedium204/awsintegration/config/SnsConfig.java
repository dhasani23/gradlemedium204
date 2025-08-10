package com.gradlemedium204.awsintegration.config;

import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sns.SnsAsyncClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.StringUtils;

import java.net.URI;

/**
 * SNS specific configuration for topics and message publishing setup.
 * This class provides configuration beans for synchronous and asynchronous
 * Amazon SNS clients used for message publishing operations.
 *
 * @since 1.0.0
 */
@Configuration
public class SnsConfig {

    private final AwsProperties awsProperties;
    private final AwsCredentialsProvider awsCredentialsProvider;
    private final ClientOverrideConfiguration clientOverrideConfiguration;
    private final SdkHttpClient httpClient;

    /**
     * Constructor with required dependencies.
     *
     * @param awsProperties AWS configuration properties
     * @param awsCredentialsProvider AWS credentials provider
     * @param clientOverrideConfiguration AWS client configuration
     * @param httpClient HTTP client for AWS SDK
     */
    @Autowired
    public SnsConfig(
            AwsProperties awsProperties,
            AwsCredentialsProvider awsCredentialsProvider,
            ClientOverrideConfiguration clientOverrideConfiguration,
            SdkHttpClient httpClient) {
        this.awsProperties = awsProperties;
        this.awsCredentialsProvider = awsCredentialsProvider;
        this.clientOverrideConfiguration = clientOverrideConfiguration;
        this.httpClient = httpClient;
    }

    /**
     * Configures and provides a synchronous Amazon SNS client bean.
     * This client can be used for synchronous operations on SNS topics.
     *
     * @return SnsClient client for synchronous SNS operations
     */
    @Bean
    public SnsClient snsClient() {
        // Configure region
        Region region = Region.US_EAST_1; // Default region
        if (StringUtils.hasText(awsProperties.getRegion())) {
            region = Region.of(awsProperties.getRegion());
        }

        // Configure custom endpoint if provided (for local development with LocalStack)
        URI endpointOverride = null;
        if (StringUtils.hasText(awsProperties.getSnsEndpoint())) {
            endpointOverride = URI.create(awsProperties.getSnsEndpoint());
        }
        
        // Build and return the client
        return SnsClient.builder()
                .credentialsProvider(awsCredentialsProvider)
                .overrideConfiguration(clientOverrideConfiguration)
                .httpClient(httpClient)
                .region(region)
                .endpointOverride(endpointOverride)
                .build();
    }

    /**
     * Configures and provides an asynchronous Amazon SNS client bean.
     * This client can be used for asynchronous, non-blocking operations 
     * on SNS topics with improved throughput.
     *
     * @return SnsAsyncClient client for asynchronous SNS operations
     */
    @Bean
    public SnsAsyncClient snsAsyncClient() {
        // Configure region
        Region region = Region.US_EAST_1; // Default region
        if (StringUtils.hasText(awsProperties.getRegion())) {
            region = Region.of(awsProperties.getRegion());
        }

        // Configure custom endpoint if provided (for local development with LocalStack)
        URI endpointOverride = null;
        if (StringUtils.hasText(awsProperties.getSnsEndpoint())) {
            endpointOverride = URI.create(awsProperties.getSnsEndpoint());
        }

        // FIXME: Consider tuning thread pool size for async operations based on expected load
        // FIXME: Need to implement proper shutdown handling for async client
        
        // Build and return the client
        return SnsAsyncClient.builder()
                .credentialsProvider(awsCredentialsProvider)
                .overrideConfiguration(clientOverrideConfiguration)
                .region(region)
                .endpointOverride(endpointOverride)
                .build();
    }
}