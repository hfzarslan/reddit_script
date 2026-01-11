# Reddit Pain Point Analyzer

A Python tool to analyze Reddit communities and identify common pain points, problems, and challenges discussed by users. This tool helps understand community needs and surface frequently mentioned issues.

## Purpose

This application reads posts and comments from specified subreddits to identify and aggregate common problems discussed by community members. The goal is to understand what challenges people face and potentially develop solutions to help these communities.

## Features

- **Pain Point Detection**: Automatically identifies posts and comments mentioning problems, struggles, or challenges
- **Multi-Subreddit Analysis**: Analyze multiple subreddits in a single run
- **Structured Output**: Exports results in JSON format for further analysis
- **Configurable**: Easily customize target subreddits and analysis parameters

## How It Works

1. Connects to Reddit's API using PRAW (Python Reddit API Wrapper)
2. Reads recent posts from specified subreddits
3. Identifies posts/comments containing pain point indicators (keywords like "problem", "struggle", "frustrated", etc.)
4. Extracts relevant information (title, score, comments, URL)
5. Saves results to a JSON file for analysis

## Reddit API Endpoints Used

This application uses the following Reddit API endpoints:
- `/r/{subreddit}/top` - To fetch top posts from subreddits
- `/api/info` - To retrieve post and comment details
- Read-only access, no posting or voting

## Installation

### Prerequisites

- Python 3.7 or higher
- Reddit API credentials (requires approval from Reddit)

### Setup

1. Clone this repository:
```bash
git clone https://github.com/YOUR_USERNAME/reddit-pain-point-analyzer.git
cd reddit-pain-point-analyzer
```

2. Install dependencies:
```bash
pip install -r requirements.txt
```

3. Configure your Reddit API credentials:
```bash
cp .env.example .env
```

4. Edit `.env` and add your Reddit API credentials:
```
REDDIT_CLIENT_ID=your_client_id_here
REDDIT_CLIENT_SECRET=your_client_secret_here
REDDIT_USER_AGENT=PainPointAnalyzer/1.0 by /u/your_username
```

## Usage

### Basic Usage

Run the analyzer with default settings:
```bash
python reddit_pain_point_analyzer.py
```

### Customize Subreddits

Edit `reddit_pain_point_analyzer.py` and modify the `subreddits_to_analyze` list:
```python
subreddits_to_analyze = [
    'Entrepreneur',
    'SaaS',
    'startups',
    'webdev',
    'productivity'
]
```

### Output

The script generates a `pain_points_analysis.json` file containing:
- Identified pain points with full context
- Post scores and engagement metrics
- Links to original discussions
- Timestamps and metadata

Example output structure:
```json
{
  "total_subreddits_analyzed": 3,
  "results": [
    {
      "subreddit": "Entrepreneur",
      "analyzed_posts": 50,
      "pain_points_found": 23,
      "pain_points": [
        {
          "title": "Struggling with customer acquisition",
          "score": 145,
          "num_comments": 67,
          "url": "https://reddit.com/r/...",
          "created_utc": "2026-01-10T14:23:00"
        }
      ]
    }
  ]
}
```

## Intended Subreddits

This tool is designed to analyze communities where people discuss problems and seek solutions:

- **r/Entrepreneur** - Business and startup challenges
- **r/SaaS** - Software-as-a-Service product issues
- **r/startups** - Startup-related problems
- **r/webdev** - Web development pain points
- **r/productivity** - Productivity and workflow issues
- **r/smallbusiness** - Small business challenges

## Benefits to Reddit Communities

- **Problem Visibility**: Helps surface common issues that affect many users
- **Community Understanding**: Provides insights into what matters to community members
- **Solution Development**: Enables creation of tools and resources to address common pain points
- **Read-Only**: Does not post, comment, or vote - purely analytical

## API Rate Limits

This tool respects Reddit's API rate limits:
- Maximum 60 requests per minute
- Implements delays between requests
- Uses pagination appropriately

## Privacy and Data Handling

- Only analyzes publicly available posts and comments
- Does not collect personal information
- Does not store user profiles or private data
- Results contain only post titles, snippets, and public URLs
- No data is sold or shared with third parties

## Compliance with Reddit Policies

This tool is designed to comply with Reddit's:
- Terms of Service
- API Terms of Use
- Responsible Builder Policy
- Developer Data Protection Addendum

**Important**: This tool is for research and community analysis purposes only. It does not:
- Train AI/ML models on Reddit data
- Scrape data for commercial resale
- Circumvent rate limits or access restrictions
- Use data for advertising or targeting

## Requirements for Reddit API Access

To use this tool, you must:
1. Apply for Reddit API access through the Responsible Builder Policy
2. Receive approval from Reddit
3. Obtain valid API credentials
4. Comply with all Reddit policies and terms

## License

MIT License - See LICENSE file for details

## Contributing

Contributions are welcome! Please open an issue or submit a pull request.

## Disclaimer

This tool requires official Reddit API approval. You must comply with all Reddit policies and terms of service. The authors are not responsible for any misuse of this tool.

## Support

For issues or questions:
- Open an issue on GitHub
- Check Reddit's API documentation: https://www.reddit.com/dev/api

## Version

Current version: 1.0.0

## Author

Created as a community analysis tool to help identify and address common problems discussed on Reddit.
