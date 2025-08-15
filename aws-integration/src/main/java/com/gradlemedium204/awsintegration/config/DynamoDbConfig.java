package com.gradlemedium204.awsintegration.config;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbAsyncClient;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.URI;

/**
 * DynamoDB specific configuration for table access and operations setup.
 * This class provides Spring beans for DynamoDB client access with
 * both synchronous and asynchronous capabilities.
 * 
 * @since 1.0.0
 */
@Configuration
public class DynamoDbConfig {
    
    /**
     * AWS configuration properties
     */
    private final AwsProperties awsProperties;
    
    /**
     * Client configuration for AWS SDK
     */
    private final ClientOverrideConfiguration clientOverrideConfiguration;
    
    /**
     * HTTP client for AWS SDK
     */
    private final SdkHttpClient httpClient;
    
    /**
     * Constructor for DynamoDbConfig
     * 
     * @param awsProperties AWS configuration properties
     * @param clientOverrideConfiguration Client configuration for AWS SDK
     * @param httpClient HTTP client for AWS SDK
     */
    @Autowired
    public DynamoDbConfig(
            AwsProperties awsProperties,
            ClientOverrideConfiguration clientOverrideConfiguration,
            SdkHttpClient httpClient) {
        this.awsProperties = awsProperties;
        this.clientOverrideConfiguration = clientOverrideConfiguration;
        this.httpClient = httpClient;
    }
    
    /**
     * Configure and create a synchronous DynamoDB client bean.
     * If a custom endpoint is specified in properties, it will be used instead of default AWS endpoints.
     * 
     * @return Configured DynamoDbClient client
     */
    @Bean
    public DynamoDbClient dynamoDbClient() {
        // Apply credentials if provided
        StaticCredentialsProvider credentialsProvider = null;
        if (awsProperties.getAccessKey() != null && awsProperties.getSecretKey() != null) {
            AwsBasicCredentials credentials = AwsBasicCredentials.create(
                    awsProperties.getAccessKey(),
                    awsProperties.getSecretKey());
            credentialsProvider = StaticCredentialsProvider.create(credentials);
        }
        
        // Apply custom endpoint if provided, otherwise use default with region
        URI endpointOverride = null;
        if (awsProperties.getDynamoDbEndpoint() != null && !awsProperties.getDynamoDbEndpoint().isEmpty()) {
            endpointOverride = URI.create(awsProperties.getDynamoDbEndpoint());
        }
        
        // Apply region if provided
        Region region = null;
        if (awsProperties.getRegion() != null) {
            region = Region.of(awsProperties.getRegion());
        }
        
        // Build the client using the builder method
        return DynamoDbClient.builder()
                .credentialsProvider(credentialsProvider)
                .overrideConfiguration(clientOverrideConfiguration)
                .httpClient(httpClient)
                .endpointOverride(endpointOverride)
                .region(region)
                .build();
    }
    
    /**
     * Configure and create an asynchronous DynamoDB client bean.
     * Uses the same configuration as the synchronous client but with asynchronous capabilities.
     * 
     * @return Configured DynamoDbAsyncClient client
     */
    @Bean
    public DynamoDbAsyncClient dynamoDbAsyncClient() {
        // Apply credentials if provided
        StaticCredentialsProvider credentialsProvider = null;
        if (awsProperties.getAccessKey() != null && awsProperties.getSecretKey() != null) {
            AwsBasicCredentials credentials = AwsBasicCredentials.create(
                    awsProperties.getAccessKey(),
                    awsProperties.getSecretKey());
            credentialsProvider = StaticCredentialsProvider.create(credentials);
        }
        
        // Apply custom endpoint if provided, otherwise use default with region
        URI endpointOverride = null;
        if (awsProperties.getDynamoDbEndpoint() != null && !awsProperties.getDynamoDbEndpoint().isEmpty()) {
            endpointOverride = URI.create(awsProperties.getDynamoDbEndpoint());
        }
        
        // Apply region if provided
        Region region = null;
        if (awsProperties.getRegion() != null) {
            region = Region.of(awsProperties.getRegion());
        }
        
        // TODO: Optimize thread pool configuration for async client
        
        // Build the client using the builder method
        return DynamoDbAsyncClient.builder()
                .credentialsProvider(credentialsProvider)
                .overrideConfiguration(clientOverrideConfiguration)
                .endpointOverride(endpointOverride)
                .region(region)
                .build();
    }
}