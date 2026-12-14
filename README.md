# 🏃‍♀️ JobsDash

> **Status: archived.** JobsDash was the first version of an idea that became [SeuTrampo](https://seutrampo.tech), a platform that shows remote tech jobs open to your country. I don't maintain this repo anymore. It's kept here as the v1: a Streamlit dashboard on top of `jobspy`, with Redis caching, a circuit breaker and rate limiting.

A powerful, real-time job scraping dashboard built with **Streamlit** and **jobspy**. This application allows users to search for job positions across multiple job boards simultaneously (coming soon), with an intuitive web interface and interactive results display.

## 🛠️ Technology Stack

### **Frontend & Framework**
- **Streamlit**: Web application framework
- **Pandas**: Data manipulation and analysis
- **HTML/Markdown**: Rich text rendering

### **Backend & Scraping**
- **jobspy**: Multi-site job scraping library
- **Python 3.8+**: Core programming language
- **Session State**: Persistent data management

### **Caching & Performance**
- **Redis**: High-performance caching and data storage
- **TTL Management**: Automatic cache expiration (configurable)
- **Circuit Breaker**: Resilient error handling
- **Connection Pooling**: Optimized Redis connections

## 🚀 Quick Start

### **Basic Setup**
```bash
git clone https://github.com/angelinopires/jobs-dash.git
cd jobs-dash
python3 -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
pip install -r requirements.txt
streamlit run dashboard.py
```

### **Redis Setup**
```bash
# Start Redis using Docker Compose
docker-compose up -d redis

# Or install locally
sudo apt-get install redis-server
```

### **Development Setup** (with code quality tools)
```bash
pip install -e .[dev]     # Install Black, flake8, isort, mypy
```

## 🎯 Usage

```bash
docker-compose up -d redis

# Start the dashboard
source venv/bin/activate
streamlit run dashboard.py
```

Open `http://localhost:8501` in your browser.

## 🧪 Testing

> **Known issue:** 3 tests fail on current dependencies (a hardcoded year and pandas `copy=False`, deprecated). Not fixed because the project is archived.

This project uses **pytest** for fast, reliable unit testing with parallel execution and coverage reporting.

### **Quick Test Commands**

```bash
# Run all tests in parallel (fastest)
pytest -n auto

# Run all tests sequentially
pytest

# Run specific test file
pytest core/filters/tests -v

# Run tests with coverage (optional)
pytest --cov=. --cov-report=html

# Run only unit tests (exclude slow tests)
pytest -m "not slow" -n auto

# Run specific test categories
pytest -m "scraper"     # Scraper-related tests
pytest -m "display"     # Display/UI tests
pytest -m "cache"       # Caching tests
pytest -m "rate_limit"  # Rate limiting tests
```

### **Test Categories**

- **Unit Tests** (`-m unit`): Fast, isolated function tests
- **Scraper Tests** (`-m scraper`): Job scraping functionality
- **Display Tests** (`-m display`): Dashboard UI and formatting
- **Cache Tests** (`-m cache`): Redis and caching systems
- **Rate Limit Tests** (`-m rate_limit`): Circuit breaker and rate limiting

## 🔧 Customization

### **Adding New Job Sites**
1. Check `jobspy` documentation for supported sites
2. Add site name to `site_options` list
3. Update default selection if needed

### **Styling Changes**
- Modify `st.set_page_config()` for page appearance
- Update emojis and text for different themes
- Adjust column layouts with `st.columns()`

## 🚨 Troubleshooting

### **Common Issues**

1. **"No jobs found"**
   - Check your search terms and location
   - Verify selected sites are available
   - Try different country settings

2. **Scraping errors**
   - Ensure stable internet connection
   - Some sites may block automated requests
   - Try reducing results count

3. **Missing dependencies**
   ```bash
   pip install --upgrade streamlit pandas jobspy
   ```

4. **Port conflicts**
   ```bash
   streamlit run dashboard.py --server.port 8502
   ```

### **Performance Tips**
- Start with fewer results (5-10) for faster scraping
- Use specific search terms for better results
- Select fewer sites for quicker responses

## 📊 Data Structure

### **Job Object Fields**
```python
{
    'title': 'Software Engineer',
    'company': 'Tech Corp',
    'location': 'San Francisco, CA',
    'date_posted': '2024-01-15',
    'description': 'Full job description...',
    'salary': '$100k - $150k',
    'job_url': 'https://example.com/job',
    'source': 'linkedin'
}
```

### **Supported Job Sites**
- **LinkedIn**: Professional networking platform
- **Indeed**: Global job search engine
- **Glassdoor**: Company reviews and job listings
- **ZipRecruiter**: AI-powered job matching

### **🔄 Next Steps**
Move this repository to a more robust environment with background workers to enable:

- [ ] **Analytics processing** - Daily → Weekly → Monthly aggregation
- [ ] **Cache warming** - Pre-populate popular searches
- [ ] **Multi-region Redis** - Global cache distribution
- [ ] **Popular search updates** - Automatic trending job search updates
- [ ] **Scheduled maintenance** - Background cache optimization


## 🤝 Contributing

### **Development Setup**
1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Test thoroughly
5. Submit a pull request


## 📝 License

This project is open source and available under the [MIT License](LICENSE).

---

**Happy job hunting! 🎯**
