package io.github.abhinav343.accounts;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

/**
 * Knows who may use Burst Relay. People sign in with GitHub and get a signed pass, which the relay checks by itself. The relay never
 * asks this service anything, so alerts go out whether it runs or not.
 */
@SpringBootApplication
@EnableConfigurationProperties(Settings.class)
public class AccountsApplication {
    public static void main(String[] args) {
        SpringApplication.run(AccountsApplication.class, args);
    }
}
