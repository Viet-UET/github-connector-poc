# POC – Build a GitHub Simple Connector 

Status Not started 

## Objective 

Build a very simple GitHub connector as the first ONTEXA connector POC. 

- Use an existing open source GitHub connector implementation as the starting point instead of building everything from scratch. 

Recommended reference: 

```
https://github.com/airbytehq/airbyte/tree/master/airbyte-integrations/connectors/source-
github
```

Airbyte Python CDKo 

```
https://github.com/airbytehq/airbyte-python-cdk
```

## Input 

GitHub repository URL. 

Example: 

```
https://github.com/owner/repository
```

Authentication can use a GitHub Personal Access Token if required. 

## Scope 

Retrieve basic GitHub repository data, including at least: 

Repository information 

Issues 

Pull Requests 

- Commits 

Contributors / Users 

POC – Build a Simple GitHub Connector 

1 

- Reuse or adapt the open source Airbyte GitHub connector implementation where practical. 

## Output 

Store the retrieved data as JSON files. 

Example: 

```
output/
├── repository.json
├── issues.json
├── pull_requests.json
├── commits.json
└── users.json
```

Example `issues.json` : 

```
[
  {
    "id": 12345,
    "number": 42,
    "title": "Fix login crash",
    "state": "open",
    "user": {
      "id": 100,
      "login": "john"
    },
    "assignees": [],
    "created_at": "2026-08-01T10:00:00Z",
    "updated_at": "2026-08-02T10:00:00Z",
    "html_url": "https://github.com/owner/repository/issues/42"
  }
]
```

Keep the source data as close as reasonably possible to the GitHub API response. Avoid premature normalization. 

## Expected Result 

Running: 

```
python main.py https://github.com/owner/repository
```

POC – Build a Simple GitHub Connector 

2 

### should produce: 

```
output/
├── repository.json
├── issues.json
├── pull_requests.json
├── commits.json
└── users.json
```

- The goal of this ticket is simply to prove that we can reuse an open source connector implementation to extract GitHub data into local JSON files. 

POC – Build a Simple GitHub Connector 

3 

