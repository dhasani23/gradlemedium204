package com.gradlemedium204.awsintegration.config;

import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.StringUtils;

import java.net.URI;

/**
 * SQS specific configuration for queues and message consumption setup.
 * This class provides configuration beans for synchronous and asynchronous
 * Amazon SQS clients used for message queue operations.
 *
 * @since 1.0.0
 */
@Configuration
public class SqsConfig {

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
    public SqsConfig(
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
     * Configures and provides a synchronous Amazon SQS client bean.
     * This client can be used for synchronous operations on SQS queues.
     *
     * @return SqsClient client for synchronous SQS operations
     */
    @Bean
    public SqsClient sqsClient() {
        // Configure region
        Region region = Region.US_EAST_1; // Default region
        if (StringUtils.hasText(awsProperties.getRegion())) {
            region = Region.of(awsProperties.getRegion());
        }

        // Configure custom endpoint if provided (for local development with LocalStack)
        URI endpointOverride = null;
        if (StringUtils.hasText(awsProperties.getSqsEndpoint())) {
            endpointOverride = URI.create(awsProperties.getSqsEndpoint());
        }

        // TODO: Add support for configuring request queue size when needed
        // TODO: Consider adding custom request handlers for logging or metrics
        
        // Build and return the client
        return SqsClient.builder()
                .credentialsProvider(awsCredentialsProvider)
                .overrideConfiguration(clientOverrideConfiguration)
                .httpClient(httpClient)
                .region(region)
                .endpointOverride(endpointOverride)
                .build();
    }

    /**
     * Configures and provides an asynchronous Amazon SQS client bean.
     * This client can be used for asynchronous, non-blocking operations 
     * on SQS queues for improved throughput in high-volume scenarios.
     *
     * @return SqsAsyncClient client for asynchronous SQS operations
     */
    @Bean
    public SqsAsyncClient sqsAsyncClient() {
        // Configure region
        Region region = Region.US_EAST_1; // Default region
        if (StringUtils.hasText(awsProperties.getRegion())) {
            region = Region.of(awsProperties.getRegion());
        }

        // Configure custom endpoint if provided (for local development with LocalStack)
        URI endpointOverride = null;
        if (StringUtils.hasText(awsProperties.getSqsEndpoint())) {
            endpointOverride = URI.create(awsProperties.getSqsEndpoint());
        }

        // FIXME: Need to implement proper shutdown handling for async client
        // FIXME: Consider tuning thread pool size for async operations based on expected load
        
        // Build and return the client
        return SqsAsyncClient.builder()
                .credentialsProvider(awsCredentialsProvider)
                .overrideConfiguration(clientOverrideConfiguration)
                .region(region)
                .endpointOverride(endpointOverride)
                .build();
    }
}