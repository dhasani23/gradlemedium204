package com.gradlemedium204.awsintegration.factory;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sqs.SqsClient;
import com.gradlemedium204.awsintegration.config.AwsProperties;

import java.net.URI;
import java.time.Duration;

/**
 * Factory class for creating and configuring AWS service clients.
 * Provides methods to create pre-configured clients for SNS, SQS, and DynamoDB
 * using the configuration properties specified in AwsProperties.
 *
 * This factory centralizes the client creation logic to ensure consistent
 * configuration across all AWS services used in the application.
 *
 * @since 1.0.0
 */
public class AwsClientFactory {

    /**
     * AWS configuration properties
     */
    private final AwsProperties awsProperties;

    /**
     * Constructor that initializes the factory with AWS properties.
     *
     * @param awsProperties AWS configuration properties
     */
    public AwsClientFactory(AwsProperties awsProperties) {
        this.awsProperties = awsProperties;
    }

    /**
     * Creates and configures an Amazon SNS client.
     *
     * @return Configured SnsClient client
     */
    public SnsClient createSnsClient() {
        // Use endpoint if specified, otherwise use region
        URI endpointOverride = null;
        if (awsProperties.getSnsEndpoint() != null && !awsProperties.getSnsEndpoint().isEmpty()) {
            endpointOverride = URI.create(awsProperties.getSnsEndpoint());
        }
        
        // Configure region
        Region region = null;
        if (awsProperties.getRegion() != null) {
            region = Region.of(awsProperties.getRegion());
        }
        
        return SnsClient.builder()
                .credentialsProvider(StaticCredentialsProvider.create(createCredentials()))
                .overrideConfiguration(createClientOverrideConfiguration())
                .httpClient(createHttpClient())
                .region(region)
                .endpointOverride(endpointOverride)
                .build();
    }

    /**
     * Creates and configures an Amazon SQS client.
     *
     * @return Configured SqsClient client
     */
    public SqsClient createSqsClient() {
        // Use endpoint if specified, otherwise use region
        URI endpointOverride = null;
        if (awsProperties.getSqsEndpoint() != null && !awsProperties.getSqsEndpoint().isEmpty()) {
            endpointOverride = URI.create(awsProperties.getSqsEndpoint());
        }
        
        // Configure region
        Region region = null;
        if (awsProperties.getRegion() != null) {
            region = Region.of(awsProperties.getRegion());
        }
        
        return SqsClient.builder()
                .credentialsProvider(StaticCredentialsProvider.create(createCredentials()))
                .overrideConfiguration(createClientOverrideConfiguration())
                .httpClient(createHttpClient())
                .region(region)
                .endpointOverride(endpointOverride)
                .build();
    }

    /**
     * Creates and configures an Amazon DynamoDB client.
     *
     * @return Configured DynamoDbClient client
     */
    public DynamoDbClient createDynamoDbClient() {
        // Use endpoint if specified, otherwise use region
        URI endpointOverride = null;
        if (awsProperties.getDynamoDbEndpoint() != null && !awsProperties.getDynamoDbEndpoint().isEmpty()) {
            endpointOverride = URI.create(awsProperties.getDynamoDbEndpoint());
        }
        
        // Configure region
        Region region = null;
        if (awsProperties.getRegion() != null) {
            region = Region.of(awsProperties.getRegion());
        }
        
        return DynamoDbClient.builder()
                .credentialsProvider(StaticCredentialsProvider.create(createCredentials()))
                .overrideConfiguration(createClientOverrideConfiguration())
                .httpClient(createHttpClient())
                .region(region)
                .endpointOverride(endpointOverride)
                .build();
    }

    /**
     * Creates AWS credentials using access key and secret key from properties.
     *
     * @return AWS credentials object
     */
    public AwsCredentials createCredentials() {
        // FIXME: Consider using a more secure credential provider for production environments
        String accessKey = awsProperties.getAccessKey();
        String secretKey = awsProperties.getSecretKey();
        
        if (accessKey == null || secretKey == null) {
            throw new IllegalStateException("AWS access key or secret key is not configured");
        }
        
        return AwsBasicCredentials.create(accessKey, secretKey);
    }
    
    /**
     * Creates a client configuration with timeout settings from properties.
     *
     * @return ClientOverrideConfiguration with configured timeouts
     */
    private ClientOverrideConfiguration createClientOverrideConfiguration() {
        ClientOverrideConfiguration.Builder builder = ClientOverrideConfiguration.builder();
        
        // Apply custom timeout settings if provided
        if (awsProperties.getConnectionTimeout() > 0) {
            builder.apiCallTimeout(Duration.ofMillis(awsProperties.getConnectionTimeout()));
        }
        
        if (awsProperties.getSocketTimeout() > 0) {
            builder.apiCallAttemptTimeout(Duration.ofMillis(awsProperties.getSocketTimeout()));
        }
        
        // TODO: Add other client configuration parameters as needed
        // Such as retry policy, proxy settings, etc.
        
        return builder.build();
    }
    
    /**
     * Creates an HTTP client with timeout settings from properties.
     * 
     * @return SdkHttpClient configured with timeouts
     */
    private SdkHttpClient createHttpClient() {
        ApacheHttpClient.Builder builder = ApacheHttpClient.builder();
        
        // Apply custom timeout settings if provided
        if (awsProperties.getConnectionTimeout() > 0) {
            builder.connectionTimeout(Duration.ofMillis(awsProperties.getConnectionTimeout()));
        }
        
        if (awsProperties.getSocketTimeout() > 0) {
            builder.socketTimeout(Duration.ofMillis(awsProperties.getSocketTimeout()));
        }
        
        return builder.build();
    }
}