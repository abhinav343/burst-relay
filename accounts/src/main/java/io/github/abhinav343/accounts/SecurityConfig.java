package io.github.abhinav343.accounts;

import jakarta.servlet.DispatcherType;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.http.HttpClient;
import java.time.Duration;
import java.time.InstantSource;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.http.converter.FormHttpMessageConverter;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.Authentication;
import org.springframework.security.oauth2.client.OAuth2AuthorizedClient;
import org.springframework.security.oauth2.client.endpoint.RestClientAuthorizationCodeTokenResponseClient;
import org.springframework.security.oauth2.client.http.OAuth2ErrorResponseErrorHandler;
import org.springframework.security.oauth2.client.registration.ClientRegistration;
import org.springframework.security.oauth2.client.registration.ClientRegistrationRepository;
import org.springframework.security.oauth2.client.registration.InMemoryClientRegistrationRepository;
import org.springframework.security.oauth2.client.userinfo.DefaultOAuth2UserService;
import org.springframework.security.oauth2.client.web.OAuth2AuthorizedClientRepository;
import org.springframework.security.oauth2.core.AuthorizationGrantType;
import org.springframework.security.oauth2.core.http.converter.OAuth2AccessTokenResponseHttpMessageConverter;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.AuthenticationFailureHandler;
import org.springframework.security.web.authentication.AuthenticationSuccessHandler;
import org.springframework.security.web.authentication.SimpleUrlAuthenticationFailureHandler;
import org.springframework.security.web.authentication.SimpleUrlAuthenticationSuccessHandler;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.filter.OncePerRequestFilter;

/** Who may call what. */
@Configuration
class SecurityConfig {
    /** What a script does with an API key. No cookie counts here, so no other site can make use of one either. */
    @Bean
    @Order(1)
    SecurityFilterChain scripts(HttpSecurity http) throws Exception {
        return http.securityMatcher("/account/keys/token")
                .authorizeHttpRequests(a -> a.anyRequest().permitAll()) // the controller looks at the key
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .csrf(c -> c.disable())
                .requestCache(c -> c.disable())
                .build();
    }

    /** What a person in a browser can do. They prove who they are with the session cookie. */
    @Bean
    @Order(2)
    SecurityFilterChain browsers(HttpSecurity http, OAuth2AuthorizedClientRepository tokens, AccountService accounts) throws Exception {
        var github = new RestTemplate(patient());
        github.setErrorHandler(new OAuth2ErrorResponseErrorHandler());
        var users = new DefaultOAuth2UserService();
        users.setRestOperations(github);
        var codes = new RestClientAuthorizationCodeTokenResponseClient();
        codes.setRestClient(RestClient.builder().requestFactory(patient())
                .configureMessageConverters(c -> c.disableDefaults().addCustomConverter(new FormHttpMessageConverter())
                        .addCustomConverter(new OAuth2AccessTokenResponseHttpMessageConverter()))
                .defaultStatusHandler(new OAuth2ErrorResponseErrorHandler()).build());
        return http
                .authorizeHttpRequests(a -> a
                        .dispatcherTypeMatchers(DispatcherType.ERROR).permitAll()
                        .requestMatchers("/account/version", "/actuator/health").permitAll()
                        .anyRequest().authenticated())
                .oauth2Login(o -> o
                        .loginPage("/") // the relay's page; without this Spring makes one of its own
                        .authorizedClientRepository(tokens)
                        .tokenEndpoint(t -> t.accessTokenResponseClient(codes))
                        .userInfoEndpoint(u -> u.userService(new GitHubSignIn(users, accounts)))
                        .successHandler(signedIn())
                        .failureHandler(notSignedIn()))
                .logout(l -> l.logoutUrl("/account/sign-out").logoutSuccessHandler((_, answer, _) -> answer.setStatus(204)))
                .csrf(c -> c.spa()) // another site can make a browser send the cookie, but not read XSRF-TOKEN and repeat it in a header
                .requestCache(c -> c.disable()) // or looking would already start a session
                .exceptionHandling(e -> e
                        .authenticationEntryPoint((_, answer, _) -> Problems.write(answer, 401, "sign in first"))
                        .accessDeniedHandler((_, answer, _) -> Problems.write(answer, 403, "this did not come from the page; load it again")))
                .build();
    }

    /** Sessions are short, see application.yaml, until somebody has signed in. */
    private static AuthenticationSuccessHandler signedIn() {
        return new SimpleUrlAuthenticationSuccessHandler("/#send") {
            @Override
            public void onAuthenticationSuccess(HttpServletRequest request, HttpServletResponse answer, Authentication who) throws IOException, ServletException {
                request.getSession().setMaxInactiveInterval((int) Duration.ofHours(8).toSeconds());
                super.onAuthenticationSuccess(request, answer, who);
            }
        };
    }

    /** Spring would start a session here to remember what went wrong, and anybody could fill our memory with those. */
    private static AuthenticationFailureHandler notSignedIn() {
        var h = new SimpleUrlAuthenticationFailureHandler("/?signin=failed#send");
        h.setAllowSessionCreation(false);
        return h;
    }

    /** Nobody we call gets more than ten seconds, or their slow day would use up our threads. */
    static JdkClientHttpRequestFactory patient() {
        var f = new JdkClientHttpRequestFactory(HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build());
        f.setReadTimeout(Duration.ofSeconds(10));
        return f;
    }

    /** Written out by hand, because the ready-made one for GitHub asks for the scope read:user. Without a scope we see only what is public. */
    @Bean
    ClientRegistrationRepository github(Settings s) {
        return new InMemoryClientRegistrationRepository(ClientRegistration.withRegistrationId("github")
                .clientId(s.github().clientId())
                .clientSecret(s.github().clientSecret())
                .authorizationGrantType(AuthorizationGrantType.AUTHORIZATION_CODE)
                .redirectUri(s.site() + "/login/oauth2/code/github") // never made from the request, which can be forged
                .authorizationUri(s.github().authorize())
                .tokenUri(s.github().token())
                .userInfoUri(s.github().user())
                .userNameAttributeName("id")
                .clientSettings(ClientRegistration.ClientSettings.builder().requireProofKey(true).build())
                .build());
    }

    @Bean
    Passes passes(Settings s) {
        return new Passes(s.signingKey(), s.checkKeys(), InstantSource.system());
    }

    /** Comes before everything else, so that a flood costs us little. */
    @Bean
    FilterRegistrationBean<OncePerRequestFilter> limits() {
        var guessing = new Limits(20, InstantSource.system()); // where somebody could try keys, or make us call GitHub
        var rest = new Limits(120, InstantSource.system());
        var filter = new FilterRegistrationBean<OncePerRequestFilter>(new OncePerRequestFilter() {
            @Override
            protected void doFilterInternal(HttpServletRequest request, HttpServletResponse answer, FilterChain next) throws ServletException, IOException {
                var path = request.getServletPath(); // decoded, or writing one letter as %6f would get round this
                var which = path.startsWith("/oauth2/") || path.startsWith("/account/keys/token") ? guessing : rest;
                var wait = which.waitFor(request.getRemoteAddr());
                if (wait.isZero()) {
                    next.doFilter(request, answer);
                    return;
                }
                var seconds = wait.plusMillis(999).toSeconds();
                answer.setHeader("Retry-After", String.valueOf(seconds));
                Problems.write(answer, 429, "too many requests; try again in " + seconds + " s");
            }
        });
        filter.setOrder(Ordered.HIGHEST_PRECEDENCE);
        return filter;
    }

    @Bean
    OAuth2AuthorizedClientRepository tokens() {
        return new KeepsNothing();
    }

    /** We ask GitHub once who somebody is, and then have no more use for its token. */
    static final class KeepsNothing implements OAuth2AuthorizedClientRepository {
        @Override
        public <T extends OAuth2AuthorizedClient> T loadAuthorizedClient(String registration, Authentication who, HttpServletRequest request) {
            return null;
        }

        @Override
        public void saveAuthorizedClient(OAuth2AuthorizedClient client, Authentication who, HttpServletRequest request, HttpServletResponse answer) {}

        @Override
        public void removeAuthorizedClient(String registration, Authentication who, HttpServletRequest request, HttpServletResponse answer) {}
    }
}
