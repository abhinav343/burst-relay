package io.github.abhinav343.accounts;

import java.util.List;
import java.util.Map;
import org.springframework.dao.DataAccessException;
import org.springframework.security.oauth2.client.userinfo.DefaultOAuth2UserService;
import org.springframework.security.oauth2.client.userinfo.OAuth2UserRequest;
import org.springframework.security.oauth2.client.userinfo.OAuth2UserService;
import org.springframework.security.oauth2.core.OAuth2AuthenticationException;
import org.springframework.security.oauth2.core.OAuth2Error;
import org.springframework.security.oauth2.core.user.DefaultOAuth2User;
import org.springframework.security.oauth2.core.user.OAuth2User;

/** Turns a GitHub user into one of our accounts. Of what GitHub tells us, only the number and the user name are kept. */
class GitHubSignIn implements OAuth2UserService<OAuth2UserRequest, OAuth2User> {
    private final DefaultOAuth2UserService github;
    private final AccountService accounts;

    GitHubSignIn(DefaultOAuth2UserService github, AccountService accounts) {
        this.github = github;
        this.accounts = accounts;
    }

    @Override
    public OAuth2User loadUser(OAuth2UserRequest request) {
        var user = github.loadUser(request);
        if (!(user.getAttribute("id") instanceof Number id) || !(user.getAttribute("login") instanceof String name)) {
            throw new OAuth2AuthenticationException(new OAuth2Error("no_user", "GitHub did not say who this is", null));
        }
        try {
            var account = accounts.signIn(id.longValue(), name)
                    .orElseThrow(() -> new OAuth2AuthenticationException(new OAuth2Error("blocked")));
            // The session only remembers our own id. Its name is then the account's id too.
            return new DefaultOAuth2User(List.of(), Map.of("account", account.toString()), "account");
        } catch (DataAccessException e) {
            throw new OAuth2AuthenticationException(new OAuth2Error("no_database"), e);
        }
    }
}
